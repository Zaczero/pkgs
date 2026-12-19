//! One byte image for scalar execution and detached, provenance-bearing slots.
//! Each aligned word is owned by a plain low prefix (0..=8), a complete
//! initialized nonforeign reference, or entirely by the sparse representation.

use super::*;

#[derive(Clone, Copy, PartialEq)]
struct WordState(u8);
const RICH: WordState = WordState(255);
const FULL: WordState = WordState(8);

const FIRST_CELL: u8 = FULL.0 + 1;
const CELL_LIMIT: usize = (RICH.0 - FIRST_CELL) as usize;

impl WordState {
    fn is_plain(self) -> bool {
        self.0 <= FULL.0
    }

    // The rich case is governed solely by sparse facts. Every direct
    // reference, regardless of tag number, initializes exactly one word.
    fn prefix(self) -> usize {
        usize::from(self.0.min(FULL.0))
    }

    fn cell(self) -> Option<usize> {
        (FIRST_CELL..RICH.0)
            .contains(&self.0)
            .then(|| usize::from(self.0 - FIRST_CELL))
    }
}

// Only live complete pointers consume pool entries. The tag is the only
// index: swap-removal uses the moved entry's word to repair its tag.
struct Cell<R> {
    word: usize,
    reference: Arc<Reference<R>>,
}

fn aligned_word(range: &Range<usize>) -> Option<usize> {
    (range.len() == 8 && range.start.is_multiple_of(8)).then_some(range.start / 8)
}

/// A complete initialized reference and its original bytes. Unlike issuing a
/// fresh reference, transporting this word preserves split-lane identity.
pub struct ReferenceWord<R> {
    bytes: [u8; 8],
    reference: Arc<Reference<R>>,
}

/// Frame-local storage. Decoded-only frames can omit the word index entirely.
pub struct WordStore<R> {
    value: Representation<R>,
    states: Vec<WordState>,
    cells: Vec<Cell<R>>,
}

/// Exclusive access to the byte image and its corresponding ownership map.
pub struct WordWindow<'a, R> {
    value: &'a mut Representation<R>,
    states: &'a mut [WordState],
    cells: Option<&'a mut Vec<Cell<R>>>,
}

impl<R> Default for WordStore<R> {
    fn default() -> Self {
        Self {
            value: Representation::uninitialized(0).expect("empty store"),
            states: Vec::new(),
            cells: Vec::new(),
        }
    }
}

impl<R> WordStore<R> {
    pub fn initialized_bytes(&self, range: Range<usize>) -> Result<&[u8], RepresentationError> {
        checked_bytes(&self.value, &self.states, range)
    }
    pub fn window(&mut self) -> WordWindow<'_, R> {
        WordWindow {
            value: &mut self.value,
            states: &mut self.states,
            cells: Some(&mut self.cells),
        }
    }

    pub fn len(&self) -> usize {
        self.value.len()
    }
    pub fn is_empty(&self) -> bool {
        self.value.is_empty()
    }

    pub fn clear(&mut self) {
        self.states.clear();
        // Detach the cells before a sparse destructor can unwind. Drop
        // them after the sparse owners, retaining capacity for the next call.
        let _retired = self.cells.drain(..);
        self.value.clear();
    }

    /// Extend by a whole number of words, preserving earlier suspended calls.
    pub fn append(&mut self, size: usize, tagged: bool) -> Result<(), RepresentationError> {
        if tagged && (!size.is_multiple_of(8) || self.states.len() * 8 != self.len())
            || !tagged && !self.states.is_empty()
        {
            return Err(RepresentationError::Length);
        }
        self.value.append_uninitialized(size)?;
        if tagged {
            reserve(&mut self.states, size / 8);
            self.states.resize(self.value.len() / 8, WordState(0));
        }
        Ok(())
    }

    /// Pop a compact call. It may have only plain prefixes: no sparse owner
    /// can be abandoned or carried across to the next call at the same depth.
    pub fn pop_plain(&mut self, size: usize, target: Option<&mut Self>) {
        let start = self.len().checked_sub(size).expect("active compact call");
        assert!(start.is_multiple_of(8) && self.states.len() * 8 == self.len());
        // Compact calls cannot acquire references. Checking the sparse
        // roots and the cell pool is independent of call depth or size.
        assert!(
            self.value.facts.initialized.is_empty()
                && self.value.facts.foreign.is_empty()
                && self.value.facts.fragments.is_empty()
                && self.cells.is_empty()
        );
        if let Some(target) = target {
            assert!(target.is_empty());
            reserve(&mut target.value.lanes, size);
            reserve(&mut target.states, size / 8);
            target
                .value
                .lanes
                .extend_from_slice(&self.value.lanes[start..]);
            target.states.extend_from_slice(&self.states[start / 8..]);
        }
        self.value.lanes.truncate(start);
        self.states.truncate(start / 8);
    }
}

fn empty<R>() -> RetiredRepresentationReferences<R> {
    RetiredRepresentationReferences {
        fragments: RetiredFragments::Edited(Vec::new()),
    }
}

fn words(range: &Range<usize>) -> Range<usize> {
    range.start / 8..range.end.div_ceil(8)
}

fn checked_bytes<'a, R>(
    value: &'a Representation<R>,
    states: &[WordState],
    range: Range<usize>,
) -> Result<&'a [u8], RepresentationError> {
    check(&range, value.len())?;
    if !covers(value, states, &range, false) {
        return Err(RepresentationError::Uninitialized(range));
    }
    // SAFETY: each intersected word's sole owner proved these exact lanes.
    Ok(unsafe { value.observe_initialized(range) })
}
fn covers<R>(
    value: &Representation<R>,
    states: &[WordState],
    range: &Range<usize>,
    plain: bool,
) -> bool {
    if states.is_empty() {
        return value.facts.initialized.covers(range);
    }
    // A wide, fully rich aggregate need not walk the word directory.
    if range.is_empty() || (range.len() > 8 && value.facts.initialized.covers(range)) {
        return true;
    }
    for i in words(range) {
        let state = states[i];
        let start = i * 8;
        let end = (start + 8).min(range.end);
        if state == RICH {
            if !value
                .facts
                .initialized
                .covers(&(range.start.max(start)..end))
            {
                return false;
            }
        } else if (plain && !state.is_plain()) || start + state.prefix() < end {
            return false;
        }
    }
    true
}

impl<'a, R> WordWindow<'a, R> {
    /// Borrow a decoded-only image without creating a word directory.
    pub fn sparse(value: &'a mut Representation<R>) -> Self {
        Self {
            value,
            states: &mut [],
            cells: None,
        }
    }

    fn cell(&self, range: &Range<usize>) -> Option<&Arc<Reference<R>>> {
        let slot = self.states.get(aligned_word(range)?)?.cell()?;
        Some(&self.cells.as_ref()?[slot].reference)
    }

    // Take the complete input before changing a possibly identical target.
    fn donor(&self, range: &Range<usize>) -> Option<([u8; 8], Arc<Reference<R>>)> {
        let reference = self.cell(range)?;
        let bytes = self
            .initialized_bytes(range.clone())
            .expect("initialized cell")
            .try_into()
            .expect("eight lanes");
        Some((bytes, Arc::clone(reference)))
    }

    /// Only a whole, initialized, nonforeign cell can bypass fragment assembly.
    pub fn cell_reference(&self, range: Range<usize>) -> Option<&R> {
        self.cell(&range).map(|r| &r.interpretation)
    }

    /// Snapshot one direct reference for a parallel move or frame transfer.
    pub fn reference_word(&self, range: Range<usize>) -> Option<ReferenceWord<R>> {
        let (bytes, reference) = self.donor(&range)?;
        Some(ReferenceWord { bytes, reference })
    }

    fn take_cell(&mut self, slot: usize) -> Arc<Reference<R>> {
        let cells = self.cells.as_mut().expect("tagged frame");
        let removed = cells.swap_remove(slot);
        if let Some(moved) = cells.get(slot) {
            self.states[moved.word] = WordState(FIRST_CELL + slot as u8);
        }
        removed.reference
    }

    // Keep an already sparse destination sparse, as well as excess pointers.
    fn cell_target(&self, range: &Range<usize>) -> Option<usize> {
        let i = aligned_word(range)?;
        let state = *self.states.get(i)?;
        (state != RICH && (!state.is_plain() || self.cells.as_ref()?.len() < CELL_LIMIT))
            .then_some(i)
    }

    fn publish(
        &mut self,
        word: usize,
        bytes: [u8; 8],
        reference: Arc<Reference<R>>,
    ) -> RetiredRepresentationReferences<R> {
        let cells = self.cells.as_mut().expect("tagged frame");
        let retired = if let Some(slot) = self.states[word].cell() {
            let current = &mut cells[slot].reference;
            if Arc::ptr_eq(current, &reference) {
                empty()
            } else {
                RetiredRepresentationReferences {
                    fragments: RetiredFragments::Single {
                        _reference: std::mem::replace(current, reference),
                    },
                }
            }
        } else {
            reserve(cells, 1);
            let slot = cells.len();
            cells.push(Cell { word, reference });
            self.states[word] = WordState(FIRST_CELL + slot as u8);
            empty()
        };
        self.value.lanes.as_chunks_mut::<8>().0[word] = bytes.map(MaybeUninit::new);
        retired
    }

    /// Replacing this tagged word cannot retire any reference, even if
    /// some of the plain lanes are still uninitialized.
    pub fn plain_target(&self, index: usize) -> bool {
        self.states[index].is_plain()
    }

    /// Return the low requested lanes. Upper bits are unspecified. Only a
    /// complete plain word permits the host to load all eight lanes.
    ///
    /// # Panics
    /// Requires a tagged frame, a valid word index and a length in 1..=8.
    pub fn read_word(&self, index: usize, len: u8) -> Option<u64> {
        assert!((1..=8).contains(&len));
        let state = self.states[index];
        if state == FULL {
            let word = &self.value.lanes.as_chunks::<8>().0[index];
            // SAFETY: FULL is published only after all eight lanes have been
            // initialized. No sparse edit can change a lane under this tag.
            let bytes = unsafe { MaybeUninit::array_assume_init(*word) };
            return Some(u64::from_le_bytes(bytes));
        }
        let start = index * 8;
        let range = start..start + usize::from(len);
        let bytes = if state == RICH {
            self.value.plain_bytes(range).ok()??
        } else {
            if !state.is_plain() || state.0 < len {
                return None;
            }
            // SAFETY: this word owns at least the requested plain prefix;
            // no unknown upper lane is included in the observed slice.
            unsafe { self.value.observe_initialized(range) }
        };
        Some(match bytes {
            [a] => u64::from(*a),
            [a, b] => u64::from(u16::from_le_bytes([*a, *b])),
            [a, b, c, d] => u64::from(u32::from_le_bytes([*a, *b, *c, *d])),
            word if word.len() == 8 => u64::from_le_bytes(word.try_into().expect("eight lanes")),
            _ => {
                let mut word = [0; 8];
                word[..bytes.len()].copy_from_slice(bytes);
                u64::from_le_bytes(word)
            },
        })
    }

    /// Publish all lanes immediately. Only the rich path needs a retirement
    /// receipt; the caller must not hold any lock used by a displaced owner.
    ///
    /// # Panics
    /// Requires a tagged frame and a valid word index.
    pub fn write_word(&mut self, index: usize, bits: u64) {
        let state = &mut self.states[index];
        if !state.is_plain() {
            let start = index * 8;
            drop(
                self.write_initialized(start..start + 8, &bits.to_le_bytes())
                    .expect("whole register"),
            );
        } else {
            self.value.lanes.as_chunks_mut::<8>().0[index] =
                bits.to_le_bytes().map(MaybeUninit::new);
            *state = FULL;
        }
    }

    /// Promote only intersecting words, including both *whole* edge prefixes.
    /// Cell promotion moves the original donor, never its decoded value.
    /// Promotion changes encoding, never the value, even on an abandoned edit.
    pub fn promote(&mut self, range: &Range<usize>) -> Result<(), RepresentationError> {
        check(range, self.value.len())?;
        if !self.states.is_empty() && !range.is_empty() {
            for i in words(range) {
                let state = self.states[i];
                if state == RICH {
                    continue;
                }
                let start = i * 8;
                if let Some(slot) = state.cell() {
                    let reference = self.take_cell(slot);
                    self.value.facts.fragments.reserve(1);
                    self.value.facts.fragments.insert(Fragment {
                        reference,
                        source: 0..8,
                        destination: start..start + 8,
                    });
                }
                self.value
                    .facts
                    .initialized
                    .include(&(start..start + state.prefix()));
                self.states[i] = RICH;
            }
        }
        Ok(())
    }

    /// Borrow the requested range without copying when sparse facts suffice.
    /// Facts outside `range` may be held by the word map; use this view only
    /// for the requested range.
    pub fn rich(&self, range: Range<usize>) -> Option<&Representation<R>> {
        check(&range, self.value.len()).ok()?;
        (self.states.is_empty()
            || self.states[words(&range)]
                .iter()
                .all(|&s| s == RICH || s.0 == 0))
        .then_some(self.value)
    }

    pub fn initialized_bytes(&self, range: Range<usize>) -> Result<&[u8], RepresentationError> {
        checked_bytes(self.value, self.states, range)
    }

    pub fn plain_bytes(&self, range: Range<usize>) -> Result<Option<&[u8]>, RepresentationError> {
        check(&range, self.value.len())?;
        if !range.is_empty() && !self.states.is_empty() && range.start / 8 == (range.end - 1) / 8 {
            let state = self.states[range.start / 8];
            if state == RICH {
                return self.value.plain_bytes(range);
            }
            if !state.is_plain() || range.end - (range.start / 8) * 8 > state.prefix() {
                return Ok(None);
            }
        } else if !covers(self.value, self.states, &range, true)
            || self.value.facts.foreign.overlaps(&range)
            || self
                .value
                .facts
                .fragments
                .iter_from(range.start)
                .next()
                .is_some_and(|f| !range.is_empty() && f.destination.start < range.end)
        {
            return Ok(None);
        }
        // SAFETY: the prefix or the checked union of all contributing owners
        // establishes initializedness with no reference or native lanes.
        Ok(Some(unsafe { self.value.observe_initialized(range) }))
    }

    pub fn has_foreign_origin(&self, range: Range<usize>) -> Result<bool, RepresentationError> {
        self.value.has_foreign_origin(range)
    }
    pub fn is_foreign_origin(&self, range: Range<usize>) -> Result<bool, RepresentationError> {
        self.value.is_foreign_origin(range)
    }

    pub fn project(&self, range: Range<usize>) -> Result<Representation<R>, RepresentationError> {
        let mut projected = self.value.project(range.clone())?;
        if !self.states.is_empty() {
            for i in words(&range) {
                let state = self.states[i];
                if state != RICH
                    && let Some(part) = intersect(&(i * 8..i * 8 + state.prefix()), &range)
                {
                    if let Some(slot) = state.cell() {
                        let reference =
                            Arc::clone(&self.cells.as_ref().expect("tagged frame")[slot].reference);
                        projected.facts.fragments.reserve(1);
                        projected.facts.fragments.insert(Fragment {
                            reference,
                            source: part.start - i * 8..part.end - i * 8,
                            destination: part.start - range.start..part.end - range.start,
                        });
                    }
                    projected
                        .facts
                        .initialized
                        .include(&(part.start - range.start..part.end - range.start));
                }
            }
        }
        Ok(projected)
    }

    pub fn write_initialized(
        &mut self,
        range: Range<usize>,
        bytes: &[u8],
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, self.value.len())?;
        if range.len() != bytes.len() {
            return Err(RepresentationError::Length);
        }
        if !self.states.is_empty()
            && range.start.is_multiple_of(8)
            && (1..=8).contains(&bytes.len())
        {
            let i = range.start / 8;
            let state = self.states[i];
            if bytes.len() < 8 && !state.is_plain() {
                self.promote(&range)?;
                return self.value.write_initialized(range, bytes);
            }
            let retired = if let Some(slot) = state.cell() {
                RetiredRepresentationReferences {
                    fragments: RetiredFragments::Single {
                        _reference: self.take_cell(slot),
                    },
                }
            } else if state == RICH {
                self.value.facts.forget(range.clone(), self.value.len())?
            } else {
                empty()
            };
            self.value.lanes[range].write_copy_of_slice(bytes);
            self.states[i] = if bytes.len() == 8 {
                FULL
            } else {
                WordState(state.0.max(bytes.len() as u8))
            };
            return Ok(retired);
        }
        self.promote(&range)?;
        self.value.write_initialized(range, bytes)
    }

    pub fn destination(
        &mut self,
        range: Range<usize>,
    ) -> Result<WordDestination<'_, R>, RepresentationError> {
        check(&range, self.value.len())?;
        Ok(WordDestination {
            window: WordWindow {
                value: self.value,
                states: self.states,
                cells: self.cells.as_deref_mut(),
            },
            range,
        })
    }

    pub fn copy_within(
        &mut self,
        source: Range<usize>,
        destination: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        // Whole aligned moves transport the prefix (including unknown upper
        // lanes) directly if neither word needs sparse retirement or clipping.
        if !self.states.is_empty()
            && source.len() == 8
            && destination.len() == 8
            && source.start.is_multiple_of(8)
            && destination.start.is_multiple_of(8)
            && let Some(&state) = self.states.get(source.start / 8)
            && state.is_plain()
            && let Some(target) = self.states.get_mut(destination.start / 8)
            && target.is_plain()
        {
            self.value.lanes.copy_within(source, destination.start);
            *target = state;
            return Ok(empty());
        }
        if let Some(word) = self.cell_target(&destination)
            && let Some((bytes, reference)) = self.donor(&source)
        {
            return Ok(self.publish(word, bytes, reference));
        }
        self.promote(&source)?;
        self.promote(&destination)?;
        self.value.copy_within(source, destination)
    }

    pub fn parallel_move(
        &mut self,
        moves: &[(Range<usize>, Range<usize>)],
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        for (src, dst) in moves {
            self.promote(src)?;
            self.promote(dst)?;
        }
        self.value.parallel_move(moves)
    }

    /// Move every intersecting prefix proof into the ordinary facts before
    /// staging: cancellation preserves the value, commit allocates nothing.
    pub fn prepare_replace_and_parallel_move(
        &mut self,
        replacements: &[(Range<usize>, &Representation<R>)],
        moves: &[(Range<usize>, Range<usize>)],
    ) -> Result<PreparedRepresentationEdit<'_, R>, RepresentationError> {
        for (dst, _) in replacements {
            self.promote(dst)?;
        }
        for (src, dst) in moves {
            self.promote(src)?;
            self.promote(dst)?;
        }
        self.value
            .prepare_replace_and_parallel_move(replacements, moves)
    }

    /// Store the exact word or a clipped projection in physical storage.
    ///
    /// # Safety
    /// `span` is live storage governed by `facts`, disjoint from this image.
    /// The caller excludes conflicting access for the entire transfer.
    pub unsafe fn write_into(
        &self,
        source: Range<usize>,
        facts: &mut StorageRepresentation<R, impl ByteFacts>,
        span: &crate::RawSpan<'_>,
        destination: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        if let Some(reference) = self.cell(&source) {
            check(&destination, span.len())?;
            let target = span
                .subspan(destination.clone())
                .map_err(RepresentationError::Memory)?;
            if target.len() != 8 {
                return Err(RepresentationError::Length);
            }
            // SAFETY: checked, disjoint spans under caller exclusion.
            unsafe { target.write_repr(&self.value.lanes[source]) }
                .map_err(RepresentationError::Memory)?;
            return Ok(facts.record_reference(&destination, Arc::clone(reference)));
        }
        if let Some(value) = self.rich(source.clone()) {
            // SAFETY: caller provides source exclusion and destination proof.
            return unsafe { facts.write_repr_range(span, destination, value, source) };
        }
        let projection = self.project(source)?;
        // SAFETY: detached projection cannot overlap the live physical span.
        unsafe { facts.write_repr(span, destination, &projection) }
    }
}

impl<R, B: ByteFacts> StorageRepresentation<R, B> {
    fn cell_donor(&self, range: &Range<usize>) -> Option<&Arc<Reference<R>>> {
        let reference = self.exact_object(range)?;
        (range.len() == 8 && self.initialized.covers(range) && !self.foreign.overlaps(range))
            .then_some(reference)
    }
}

/// Exclusive access to a checked destination. Defer promotion until the
/// donor is known: whole references need not visit the sparse index.
pub struct WordDestination<'a, R> {
    window: WordWindow<'a, R>,
    range: Range<usize>,
}
impl<R> WordDestination<'_, R> {
    pub fn len(&self) -> usize {
        self.range.len()
    }
    pub fn is_empty(&self) -> bool {
        self.range.is_empty()
    }
    /// Install a complete donor even if the destination needs sparse facts.
    pub fn replace_reference_word(
        mut self,
        donor: ReferenceWord<R>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        if self.len() != 8 {
            return Err(RepresentationError::Length);
        }
        if let Some(word) = self.window.cell_target(&self.range) {
            return Ok(self.window.publish(word, donor.bytes, donor.reference));
        }
        self.window.promote(&self.range)?;
        self.window.value.lanes[self.range.clone()].write_copy_of_slice(&donor.bytes);
        Ok(self
            .window
            .value
            .facts
            .record_reference(&self.range, donor.reference))
    }

    /// Copy an admitted argument with its byte facts and original reference.
    pub fn replace_window(
        mut self,
        source: &WordWindow<'_, R>,
        range: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        if let Some(word) = self.window.cell_target(&self.range)
            && let Some((bytes, reference)) = source.donor(&range)
        {
            return Ok(self.window.publish(word, bytes, reference));
        }
        if let Some(value) = source.rich(range.clone()) {
            return self.replace(value, range);
        }
        if range.len() <= 16
            && let Some(bytes) = source.plain_bytes(range.clone())?
        {
            return self.window.write_initialized(self.range, bytes);
        }
        let len = range.len();
        self.replace(&source.project(range)?, 0..len)
    }
    pub fn replace(
        mut self,
        value: &Representation<R>,
        source: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, value.len())?;
        if let Some(word) = self.window.cell_target(&self.range)
            && let Some(reference) = value.facts.cell_donor(&source)
        {
            let bytes = *value.initialized_array(source.start)?;
            return Ok(self.window.publish(word, bytes, Arc::clone(reference)));
        }
        self.window.promote(&self.range)?;
        self.window.value.replace(self.range, value, source)
    }
    pub fn fill_initialized(
        mut self,
        byte: u8,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        self.window.promote(&self.range)?;
        self.window.value.fill_initialized(self.range, byte)
    }
    pub fn write_reference(
        mut self,
        bytes: &[u8],
        interpretation: R,
    ) -> Result<RetiredRepresentationReferences<R>, RefusedReferenceWrite<R>> {
        if let Some(word) = self.window.cell_target(&self.range)
            && let Ok(bytes) = bytes.try_into()
        {
            return Ok(self
                .window
                .publish(word, bytes, Reference::issue(interpretation, 8)));
        }
        self.window
            .promote(&self.range)
            .expect("checked destination");
        self.window
            .value
            .write_reference(self.range, bytes, interpretation)
    }
    /// # Safety
    /// Same live, disjoint, synchronized physical source contract as
    /// [`StorageRepresentation::read_repr_into`].
    pub unsafe fn read_from(
        mut self,
        facts: &StorageRepresentation<R, impl ByteFacts>,
        span: &crate::RawSpan<'_>,
        source: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, span.len())?;
        if source.len() != self.len() {
            return Err(RepresentationError::Length);
        }
        if let Some(word) = self.window.cell_target(&self.range)
            && let Some(reference) = facts.cell_donor(&source)
        {
            let from = span.subspan(source).map_err(RepresentationError::Memory)?;
            let mut bytes = [0; 8];
            // SAFETY: cell_donor proves initialized lanes and caller holds
            // exclusion for this checked live span. No native lanes qualify.
            unsafe { from.read_bytes(&mut bytes) }.map_err(RepresentationError::Memory)?;
            return Ok(self.window.publish(word, bytes, Arc::clone(reference)));
        }
        self.window.promote(&self.range)?;
        // SAFETY: caller provides the source proof; promotion gave this edit
        // exclusive ownership of every lane in the destination.
        unsafe { facts.read_repr_into(span, source, self.window.value, self.range) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_and_rich_lanes_survive_projection_and_abandoned_edits() {
        let mut store = WordStore::default();
        store.append(40, true).unwrap();
        let mut w = store.window();
        w.write_word(0, 0x0807060504030201);
        drop(w.write_initialized(8..10, &[9, 10]).unwrap());
        let donor = Representation::from_reference([11, 12, 13, 14, 15, 16, 17, 18], 19);
        drop(
            w.destination(10..18)
                .unwrap()
                .replace(&donor, 0..8)
                .unwrap(),
        );
        let foreign = Representation::foreign_bytes(&[19, 20]).unwrap();
        drop(
            w.destination(18..20)
                .unwrap()
                .replace(&foreign, 0..2)
                .unwrap(),
        );
        w.write_word(3, u64::MAX);
        drop(w.write_initialized(32..34, &[1, 2]).unwrap());
        let part = w.project(6..36).unwrap();
        assert_eq!(part.initialized_bytes(0..14).unwrap(), &[
            7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20
        ]);
        assert!(part.is_foreign_origin(12..14).unwrap());
        assert!(matches!(
            part.reference(4..12).unwrap(),
            ReferenceObservation::Complete(&19)
        ));
        assert!(part.initialized_bytes(14..19).is_err());
        assert_eq!(part.initialized_bytes(18..28).unwrap(), &[
            255, 255, 255, 255, 255, 255, 255, 255, 1, 2
        ]);
        assert!(part.initialized_bytes(28..29).is_err());
        assert_eq!(w.read_word(4, 2), Some(513));
        assert_eq!(w.read_word(4, 4), None);
        drop(w.copy_within(32..40, 24..32).unwrap());
        assert_eq!(w.read_word(3, 2), Some(513));
        assert_eq!(w.read_word(3, 8), None);
        w.write_word(3, u64::MAX);
        assert_eq!(w.plain_bytes(6..10).unwrap().unwrap(), &[7, 8, 9, 10]);
        assert!(w.plain_bytes(6..11).unwrap().is_none());
        drop(
            w.prepare_replace_and_parallel_move(&[(26..34, &donor)], &[(7..10, 25..28)])
                .unwrap(),
        );
        assert!(w.project(6..36).unwrap().same_initialized_lanes(&part));
        let retired = w.write_initialized(8..16, &[0; 8]).unwrap();
        assert!(!retired.is_empty());
        assert!(matches!(
            w.project(10..18).unwrap().reference(0..8).unwrap(),
            ReferenceObservation::Incomplete
        ));
        assert!(w.is_foreign_origin(18..20).unwrap());
        w.write_word(2, 7);
        assert_eq!(w.read_word(2, 8), Some(7));
        w.write_word(1, u64::MAX);
        drop(w.copy_within(8..16, 16..24).unwrap());
        assert_eq!(w.read_word(2, 8), Some(u64::MAX));
    }

    #[test]
    fn full_word_publication_precedes_retirement() {
        let mut store = WordStore::default();
        store.append(8, true).unwrap();
        let mut w = store.window();
        let owner = Arc::new(());
        let old = Arc::downgrade(&owner);
        drop(
            w.destination(0..8)
                .unwrap()
                .write_reference(&[1; 8], owner)
                .unwrap(),
        );
        let retired = w.write_initialized(0..8, &[2; 8]).unwrap();
        assert_eq!(w.read_word(0, 8), Some(u64::from_le_bytes([2; 8])));
        assert!(old.upgrade().is_some());
        drop(retired);
        assert!(old.upgrade().is_none());

        let owner = Arc::new(());
        let old = Arc::downgrade(&owner);
        drop(
            w.destination(0..8)
                .unwrap()
                .write_reference(&[3; 8], owner)
                .unwrap(),
        );
        w.write_word(0, 4);
        assert!(old.upgrade().is_none());
    }

    #[test]
    fn complete_cells_keep_the_original_across_frames_and_unaligned_physical_storage() {
        let mut caller = WordStore::default();
        let mut callee = WordStore::default();
        caller.append(32, true).unwrap();
        callee.append(24, true).unwrap();
        let mut a = caller.window();
        let mut b = callee.window();
        drop(
            a.destination(0..8)
                .unwrap()
                .write_reference(&[7; 8], Arc::new(42))
                .unwrap(),
        );
        a.write_word(1, 99);
        assert_eq!(a.read_word(0, 1), None);
        assert!(a.plain_bytes(2..7).unwrap().is_none());
        assert!(a.plain_bytes(7..12).unwrap().is_none());
        assert_eq!(a.initialized_bytes(7..10).unwrap(), &[7, 99, 0]);
        drop(a.copy_within(0..8, 16..24).unwrap());
        drop(
            b.destination(8..16)
                .unwrap()
                .replace_window(&a, 16..24)
                .unwrap(),
        );
        assert!(Arc::ptr_eq(
            a.cell(&(0..8)).unwrap(),
            b.cell(&(8..16)).unwrap()
        ));
        let arena = crate::Arena::reserve(64).unwrap();
        let span = arena.commit(0, 64).unwrap();
        let mut facts = ArenaRepresentation::default();
        let owner = Arc::new(11);
        let old = Arc::downgrade(&owner);
        drop(
            a.destination(24..32)
                .unwrap()
                .write_reference(&[3; 8], owner)
                .unwrap(),
        );
        // SAFETY: this test exclusively owns the arena, its facts and the
        // disjoint frame images for every checked transfer.
        let retired = unsafe {
            assert!(matches!(
                b.write_into(8..16, &mut facts, &span, 60..68),
                Err(RepresentationError::Range)
            ));
            drop(b.write_into(8..16, &mut facts, &span, 3..11).unwrap());
            assert!(matches!(
                a.destination(24..32)
                    .unwrap()
                    .read_from(&facts, &span, 3..10),
                Err(RepresentationError::Length)
            ));
            assert_eq!(a.initialized_bytes(24..32).unwrap(), &[3; 8]);
            a.destination(24..32)
                .unwrap()
                .read_from(&facts, &span, 3..11)
                .unwrap()
        };
        assert!(old.upgrade().is_some());
        drop(retired);
        assert!(old.upgrade().is_none());
        assert!(Arc::ptr_eq(
            a.cell(&(0..8)).unwrap(),
            a.cell(&(24..32)).unwrap()
        ));
        let mut joined = a.project(0..8).unwrap();
        let part = a.project(27..32).unwrap();
        drop(joined.replace(3..8, &part, 0..5).unwrap());
        assert!(
            matches!(joined.reference(0..8).unwrap(), ReferenceObservation::Complete(n) if **n == 42)
        );
        drop(a.write_initialized(24..25, &[7]).unwrap());
        assert!(matches!(
            a.project(24..32).unwrap().reference(0..8).unwrap(),
            ReferenceObservation::Incomplete
        ));
        assert!(a.plain_bytes(24..25).unwrap().is_some());
        assert!(a.plain_bytes(24..32).unwrap().is_none());
    }

    #[test]
    fn cell_overflow_and_swap_removal_survive_canceled_and_committed_moves() {
        let mut store = WordStore::default();
        let spill = 8 * CELL_LIMIT;
        store.append(spill + 8, true).unwrap();
        let mut w = store.window();
        for start in (0..=spill).step_by(8) {
            drop(
                w.destination(start..start + 8)
                    .unwrap()
                    .write_reference(&(start as u64).to_le_bytes(), start)
                    .unwrap(),
            );
        }
        assert_eq!(w.cell_reference(spill - 8..spill), Some(&(spill - 8)));
        assert_eq!(w.cell_reference(spill..spill + 8), None);
        w.write_word(0, 0);
        assert_eq!(w.cell_reference(spill - 8..spill), Some(&(spill - 8)));
        drop(w.copy_within(8..16, 0..8).unwrap());
        assert_eq!(w.cell_reference(0..8), Some(&8));
        let moves = [(0..8, spill..spill + 8), (spill..spill + 8, 0..8)];
        drop(w.prepare_replace_and_parallel_move(&[], &moves).unwrap());
        let before = w.project(0..spill + 8).unwrap();
        assert_eq!(before.reference_ranges().unwrap().len(), CELL_LIMIT + 1);
        assert!(matches!(
            before.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&8)
        ));
        drop(
            w.prepare_replace_and_parallel_move(&[], &moves)
                .unwrap()
                .commit(),
        );
        let after = w.project(0..spill + 8).unwrap();
        assert!(
            matches!(after.reference(0..8).unwrap(), ReferenceObservation::Complete(&n) if n == spill)
        );
        assert!(matches!(
            after.reference(spill..spill + 8).unwrap(),
            ReferenceObservation::Complete(&8)
        ));
        assert_eq!(
            after.initialized_bytes(0..8).unwrap(),
            &(spill as u64).to_le_bytes()
        );
    }

    #[test]
    fn complete_metadata_does_not_authorize_unknown_or_foreign_lanes() {
        let mut store = WordStore::default();
        store.append(16, true).unwrap();
        let mut w = store.window();
        let mut unknown = Representation::uninitialized(8).unwrap();
        let mut foreign = Representation::foreign_bytes(&[1; 8]).unwrap();
        drop(unknown.attach_interpretation(0..8, 1).unwrap());
        drop(foreign.attach_interpretation(0..8, 2).unwrap());
        drop(
            w.destination(0..8)
                .unwrap()
                .replace(&unknown, 0..8)
                .unwrap(),
        );
        drop(
            w.destination(8..16)
                .unwrap()
                .replace(&foreign, 0..8)
                .unwrap(),
        );
        assert_eq!(w.cell_reference(0..8), None);
        assert_eq!(w.cell_reference(8..16), None);
        assert!(w.initialized_bytes(0..1).is_err());
        assert!(w.is_foreign_origin(8..16).unwrap());
        assert!(w.plain_bytes(8..16).unwrap().is_none());
    }

    #[test]
    #[cfg(panic = "unwind")]
    fn frame_clear_releases_cells_even_if_sparse_drop_panics() {
        struct Owner(bool);
        impl Drop for Owner {
            fn drop(&mut self) {
                assert!(!self.0, "sparse destructor");
            }
        }
        let mut store = WordStore::default();
        store.append(16, true).unwrap();
        let mut w = store.window();
        let cell = Arc::new(Owner(false));
        let weak = Arc::downgrade(&cell);
        drop(
            w.destination(0..8)
                .unwrap()
                .write_reference(&[1; 8], cell)
                .unwrap(),
        );
        drop(
            w.destination(8..12)
                .unwrap()
                .write_reference(&[2; 4], Arc::new(Owner(true)))
                .unwrap(),
        );
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| store.clear()));
        assert!(failure.is_err());
        assert!(weak.upgrade().is_none(), "untagged cell survived clear");
        store.append(8, true).unwrap();
        store.pop_plain(8, None);
    }
}
