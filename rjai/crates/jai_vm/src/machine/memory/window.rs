//! Short-lived access to ordinary managed bytes. A window is valid only inside
//! the transaction that proved its allocation live and excluded native writers.

use super::*;

pub(in crate::machine) struct ScalarWindow<'t, 'a> {
    tx: &'t mut MemoryTransaction<'a>,
    start: usize,
    size: usize,
    displacement: i128,
    identity: ValueAllocationIdentity,
}

impl MemoryDomain {
    pub(in crate::machine) fn with_scalar_window<T>(
        &self,
        reference: &StorageReference,
        run: impl FnOnce(&mut ScalarWindow<'_, '_>) -> T,
    ) -> Option<T> {
        self.transact(|tx| Some(run(&mut ScalarWindow::admit(tx, reference)?)))
    }
}

impl<'t, 'a> ScalarWindow<'t, 'a> {
    fn admit(tx: &'t mut MemoryTransaction<'a>, reference: &StorageReference) -> Option<Self> {
        let allocation = reference.allocation_in(tx).ok()?;
        // No deferred initialization, metadata resolution or publication
        // is allowed inside a bytecode window. The interpreter owns those.
        // Its cells are wholly inside this one allocation; with no binder
        // input at admission, writes have no input bytes to retire.
        if allocation.foreign_writable
            || allocation.input().is_some()
            || allocation.global_origin().is_some()
            || allocation.type_value().is_some()
            || allocation.symbolic().is_some()
        {
            return None;
        }
        let start = usize::try_from(
            reference
                .allocation
                .address
                .checked_sub(tx.owner.arena.base())?,
        )
        .ok()?;
        let size = usize::try_from(allocation.size).ok()?;
        Some(ScalarWindow {
            tx,
            start,
            size,
            displacement: reference.offset,
            identity: reference.allocation.value,
        })
    }

    /// Follow a captured descriptor pointer under the same exclusion, but
    /// independently prove the element allocation live and ordinary.
    pub(in crate::machine) fn follow(
        &mut self,
        reference: &StorageReference,
    ) -> Option<ScalarWindow<'_, 'a>> {
        ScalarWindow::admit(self.tx, reference)
    }
}

/// A live subrange can only be obtained from the window that admitted it.
/// Its borrow retains the admission lock through a checked access.
pub(in crate::machine) struct ScalarCell<'w, 't, 'a> {
    window: &'w mut ScalarWindow<'t, 'a>,
    range: Range<usize>,
}

impl<'t, 'a> ScalarWindow<'t, 'a> {
    /// Successful writes can displace an owner even in detached slots. Release
    /// it with this transaction, before advancing to another instruction.
    pub(in crate::machine) fn retire(
        &mut self,
        retired: jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>,
    ) -> bool {
        self.tx.state.retired.retire_references(retired)
    }

    pub(in crate::machine) fn cell(
        &mut self,
        delta: u32,
        len: u8,
    ) -> Option<ScalarCell<'_, 't, 'a>> {
        if !matches!(len, 1 | 2 | 4 | 8) {
            return None;
        }
        let relative = usize::try_from(self.displacement.checked_add(i128::from(delta))?).ok()?;
        let end = relative.checked_add(usize::from(len))?;
        if end > self.size {
            return None;
        }
        let range = self.start + relative..self.start + end;
        Some(ScalarCell {
            window: self,
            range,
        })
    }
}

impl ScalarCell<'_, '_, '_> {
    pub(in crate::machine) fn word(self) -> Option<u64> {
        let range = self.range;
        let tx = &mut self.window.tx;
        let span = tx.owner.arena.span(range.start, range.len()).ok()?;
        if !tx
            .state
            .facts
            .is_plain_initialized(range, tx.state.bump)
            .ok()?
        {
            return None;
        }
        let mut bytes = [0; 8];
        // SAFETY: range is in the admitted allocation and all lanes are plain
        // initialized. The window holds the VM lock and excludes native access.
        unsafe { span.read_bytes(&mut bytes[..span.len()]) }.ok()?;
        Some(u64::from_le_bytes(bytes))
    }

    /// Plain managed descriptor pointer. Any native, unknown or mixed lane
    /// needs the full typed load; a numeric address alone never grants access.
    pub(in crate::machine) fn storage_pointer(&self) -> Option<StorageReference> {
        let range = self.range.clone();
        let tx = &self.window.tx;
        let facts = &tx.state.facts;
        if range.len() != 8
            || facts
                .has_foreign_origin(range.clone(), tx.state.bump)
                .ok()?
        {
            return None;
        }
        facts.check_initialized(range.clone(), tx.state.bump).ok()?;
        let ReferenceInterpretation::Storage(pointer) =
            facts.exact_reference(range.clone(), tx.state.bump).ok()??
        else {
            return None;
        };
        let span = tx.owner.arena.span(range.start, 8).ok()?;
        let mut bytes = [0; 8];
        // SAFETY: all eight lanes are initialized in the locked managed window.
        unsafe { span.read_bytes(&mut bytes) }.ok()?;
        (u64::from_le_bytes(bytes) == pointer.address()).then(|| pointer.clone())
    }

    /// Native-origin pointers require the interpreter's typed reconstruction.
    pub(in crate::machine) fn has_foreign_lanes(&self) -> Result<bool, Fault> {
        let tx = &self.window.tx;
        tx.state
            .facts
            .has_foreign_origin(self.range.clone(), tx.state.bump)
            .map_err(representation_fault)
    }

    pub(in crate::machine) fn copy_into(
        self,
        target: jai_memory::WordDestination<'_, ReferenceInterpretation>,
    ) -> Result<jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>, Fault> {
        let tx = &self.window.tx;
        let arena = &tx.owner.arena;
        let span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
        // SAFETY: this live cell is held under exclusive VM access and the
        // destination slot is detached from the arena.
        unsafe { target.read_from(&tx.state.facts, &span, self.range) }
            .map_err(representation_fault)
    }

    pub(in crate::machine) fn write_word(self, value: u64) -> Result<bool, Fault> {
        let range = self.range;
        let tx = &mut self.window.tx;
        tx.state.observe_write(
            tx.owner.arena.base() + range.start as u64,
            range.len() as u64,
            Some(self.window.identity),
        );
        let bytes = value.to_le_bytes();
        let bytes = &bytes[..range.len()];
        let arena = &tx.owner.arena;
        let span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
        // SAFETY: the cell is a checked subrange of this live allocation under
        // exclusive VM access. The initialized source bytes are disjoint.
        let retired = unsafe { tx.state.facts.write_initialized_bytes(&span, range, bytes) }
            .map_err(representation_fault)?;
        Ok(self.window.retire(retired))
    }

    pub(in crate::machine) fn write_rich(
        self,
        value: &jai_memory::WordWindow<'_, ReferenceInterpretation>,
        source: Range<usize>,
    ) -> Result<bool, Fault> {
        let range = self.range;
        let tx = &mut self.window.tx;
        tx.state.observe_write(
            tx.owner.arena.base() + range.start as u64,
            range.len() as u64,
            Some(self.window.identity),
        );
        let arena = &tx.owner.arena;
        let span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
        // SAFETY: bytes and fragments travel together to the admitted live
        // range. Source slots are outside the arena. There are no native writers.
        let retired = unsafe { value.write_into(source, &mut tx.state.facts, &span, range) }
            .map_err(representation_fault)?;
        Ok(self.window.retire(retired))
    }
}
