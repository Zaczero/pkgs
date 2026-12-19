use super::*;

fn stage_fragments<R>(fragments: &Fragments<R>, source: &Range<usize>) -> Vec<Fragment<R>> {
    let mut projected = Vec::new();
    for fragment in fragments.projected(source) {
        reserve(&mut projected, 1);
        projected.push(fragment);
    }
    projected
}

impl<R, B: ByteFacts> StorageRepresentation<R, B> {
    /// Copy a detached representation into this physical owner.
    ///
    /// # Safety
    /// The supplied span is live storage governed by `self`; source lanes are
    /// detached and do not overlap it. The owner excludes conflicting access.
    pub unsafe fn write_repr(
        &mut self,
        storage: &crate::RawSpan<'_>,
        destination: Range<usize>,
        value: &Representation<R>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        // SAFETY: identical owner and exclusion contract; use the complete donor.
        unsafe { self.write_repr_range(storage, destination, value, 0..value.len()) }
    }

    /// Transfer only `source` lanes from a detached value without materializing
    /// a temporary representation. All initialization, foreign and reference
    /// facts are sliced with the bytes. Return displaced owners to the caller.
    ///
    /// # Safety
    /// `storage` is the live physical region governed by `self`, disjoint from
    /// the detached source. The owner excludes conflicting accesses.
    pub unsafe fn write_repr_range(
        &mut self,
        storage: &crate::RawSpan<'_>,
        destination: Range<usize>,
        value: &Representation<R>,
        source: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, value.len())?;
        check(&destination, storage.len())?;
        let span = storage
            .subspan(destination.clone())
            .map_err(RepresentationError::Memory)?;
        if source.len() != span.len() {
            return Err(RepresentationError::Length);
        }
        // SAFETY: checked disjoint spans under caller exclusion; no uninitialized
        // lane is interpreted as a byte value.
        unsafe { span.write_repr(&value.lanes[source.clone()]) }
            .map_err(RepresentationError::Memory)?;
        Ok(self.replace_from(destination, &value.facts, source))
    }

    /// Transfer physical `source` lanes and facts directly into an existing
    /// detached value. Uninitialized bytes are never observed as byte values.
    /// Displaced destination references remain owned by the returned receipt.
    ///
    /// # Safety
    /// `storage` belongs to these facts and is live and disjoint from `target`.
    /// The caller excludes conflicting access through the entire transfer.
    pub unsafe fn read_repr_into(
        &self,
        storage: &crate::RawSpan<'_>,
        source: Range<usize>,
        target: &mut Representation<R>,
        destination: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, storage.len())?;
        check(&destination, target.len())?;
        if source.len() != destination.len() {
            return Err(RepresentationError::Length);
        }
        let from = storage
            .subspan(source.clone())
            .map_err(RepresentationError::Memory)?;
        // SAFETY: checked, disjoint ranges; copy transports MaybeUninit lanes.
        unsafe { from.read_repr(&mut target.lanes[destination.clone()]) }
            .map_err(RepresentationError::Memory)?;
        Ok(target.facts.replace_from(destination, self, source))
    }

    /// Both intervals have already been checked and have equal lengths. The
    /// disjoint owners let us stream each projection straight into the edit.
    /// A physical span can be a prefix of a larger fact owner, so even ranges
    /// starting at zero must stop at the checked end.
    fn replace_from<D: ByteFacts>(
        &mut self,
        destination: Range<usize>,
        donor: &StorageRepresentation<R, D>,
        source: Range<usize>,
    ) -> RetiredRepresentationReferences<R> {
        let retired = if destination.is_empty() {
            Displaced::Range(Vec::new())
        } else {
            donor
                .initialized
                .copy_to(&source, &mut self.initialized, &destination);
            donor
                .foreign
                .copy_to(&source, &mut self.foreign, &destination);
            replace_fragments(
                &mut self.fragments,
                &destination,
                donor.fragments.projected(&source),
            )
        };
        RetiredRepresentationReferences {
            fragments: retired.into(),
        }
    }

    /// Copy a physical range whose facts belong to another storage owner.
    ///
    /// # Safety
    /// Both spans stay live and belong to the supplied fact owners. The caller
    /// excludes conflicting access. The physical ranges may overlap.
    pub unsafe fn copy_from(
        &mut self,
        destination_storage: &crate::RawSpan<'_>,
        destination: Range<usize>,
        source_facts: &Self,
        source_storage: &crate::RawSpan<'_>,
        source: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&destination, destination_storage.len())?;
        check(&source, source_storage.len())?;
        if source.len() != destination.len() {
            return Err(RepresentationError::Length);
        }
        if source.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let from = source_storage
            .subspan(source.clone())
            .map_err(RepresentationError::Memory)?;
        let to = destination_storage
            .subspan(destination.clone())
            .map_err(RepresentationError::Memory)?;
        // SAFETY: both spans are validated and the owner excludes conflicts.
        // The physical copy is overlap-safe; the two metadata owners are
        // disjoint borrows, so their runs and references need no staging.
        unsafe { to.copy_from(&from) }.map_err(RepresentationError::Memory)?;
        Ok(self.replace_from(destination, source_facts, source))
    }

    /// Same-owner overlap-safe physical transfer and fact movement.
    ///
    /// # Safety
    /// `storage` is the owner of these facts and remains live. Conflicting
    /// accesses are excluded for planning and commit.
    pub unsafe fn copy_within(
        &mut self,
        storage: &crate::RawSpan<'_>,
        source: Range<usize>,
        destination: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, storage.len())?;
        check(&destination, storage.len())?;
        if source.len() != destination.len() {
            return Err(RepresentationError::Length);
        }
        if source.is_empty() || source == destination {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let from = storage
            .subspan(source.clone())
            .map_err(RepresentationError::Memory)?;
        let to = storage
            .subspan(destination.clone())
            .map_err(RepresentationError::Memory)?;
        let donor_initialized = self.initialized.project(&source);
        let donor_foreign = self.foreign.project(&source);
        let donor_fragments = stage_fragments(&self.fragments, &source);

        // SAFETY: same live owner and no conflicting accesses; RawSpan copy
        // supplies memmove semantics, including when ranges overlap.
        unsafe { to.copy_from(&from) }.map_err(RepresentationError::Memory)?;
        self.initialized.replace(&destination, &donor_initialized);
        self.foreign.replace(&destination, &donor_foreign);
        let retired = replace_fragments(&mut self.fragments, &destination, donor_fragments);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }

    /// Copy one allocation's live prefix into another range and expire the
    /// source allocation from the same pre-state.
    ///
    /// `source` must be contained in `expired`, and `source` and `destination`
    /// must have equal lengths. `destination` must be disjoint from `expired`.
    /// Errors leave physical bytes and logical facts unchanged.
    ///
    /// # Safety
    /// `storage` is the physical region represented by these facts and remains
    /// live. The owner excludes conflicting accesses for the whole operation.
    pub unsafe fn copy_and_forget(
        &mut self,
        storage: &crate::RawSpan<'_>,
        source: Range<usize>,
        destination: Range<usize>,
        expired: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, storage.len())?;
        check(&destination, storage.len())?;
        check(&expired, storage.len())?;
        if source.len() != destination.len() {
            return Err(RepresentationError::Length);
        }
        if source.start < expired.start || source.end > expired.end {
            return Err(RepresentationError::Range);
        }
        if intersect(&destination, &expired).is_some() {
            return Err(RepresentationError::Range);
        }
        if source.is_empty() {
            return self.forget(expired, storage.len());
        }

        let from = storage
            .subspan(source.clone())
            .map_err(RepresentationError::Memory)?;
        let to = storage
            .subspan(destination.clone())
            .map_err(RepresentationError::Memory)?;
        let donor_initialized = self.initialized.project(&source);
        let donor_foreign = self.foreign.project(&source);
        let donor_fragments = stage_fragments(&self.fragments, &source);

        // SAFETY: both spans are bounded and disjoint, and the owner excludes
        // conflicting access.
        unsafe { to.copy_from(&from) }.map_err(RepresentationError::Memory)?;
        self.initialized.replace(&destination, &donor_initialized);
        self.initialized.erase(&expired);
        self.foreign.replace(&destination, &donor_foreign);
        self.foreign.erase(&expired);
        let mut retired = Vec::new();
        replace_fragments(&mut self.fragments, &destination, donor_fragments)
            .append_to(&mut retired);
        replace_fragments(&mut self.fragments, &expired, []).append_to(&mut retired);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }
}

impl<R> StorageRepresentation<R> {
    fn clone_facts(&self) -> Self {
        Self {
            initialized: self.initialized.clone(),
            foreign: self.foreign.clone(),
            fragments: self.fragments.clone_store(),
        }
    }
}

impl<R> Representation<R> {
    pub fn replace(
        &mut self,
        destination: Range<usize>,
        source: &Self,
        range: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&destination, self.len())?;
        check(&range, source.len())?;
        if destination.len() != range.len() {
            return Err(RepresentationError::Length);
        }
        self.lanes[destination.clone()].copy_from_slice(&source.lanes[range.clone()]);
        Ok(self.facts.replace_from(destination, &source.facts, range))
    }

    pub fn copy_within(
        &mut self,
        source: Range<usize>,
        destination: Range<usize>,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&source, self.len())?;
        check(&destination, self.len())?;
        if source.len() != destination.len() {
            return Err(RepresentationError::Length);
        }
        if source.is_empty() || source == destination {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let donor_initialized = self.facts.initialized.project(&source);
        let donor_foreign = self.facts.foreign.project(&source);
        let donor_fragments = stage_fragments(&self.facts.fragments, &source);

        self.lanes.copy_within(source, destination.start);
        self.facts
            .initialized
            .replace(&destination, &donor_initialized);
        self.facts.foreign.replace(&destination, &donor_foreign);
        let retired = replace_fragments(&mut self.facts.fragments, &destination, donor_fragments);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }

    pub fn parallel_move(
        &mut self,
        moves: &[(Range<usize>, Range<usize>)],
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        let mut total = 0usize;
        let mut destinations = Vec::new();
        reserve(&mut destinations, moves.len());
        for (source, destination) in moves {
            check(source, self.len())?;
            check(destination, self.len())?;
            if source.len() != destination.len() {
                return Err(RepresentationError::Length);
            }
            if !destination.is_empty() {
                destinations.push(destination.clone());
            }
            total = total
                .checked_add(source.len())
                .ok_or(RepresentationError::Range)?;
        }
        destinations.sort_unstable_by_key(|range| range.start);
        if destinations
            .array_windows()
            .any(|[first, second]| first.end > second.start)
        {
            return Err(RepresentationError::OverlappingDestinations);
        }
        if total == 0 {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        check_extent(total)?;
        let mut staged = Vec::new();
        reserve(&mut staged, total);
        let mut donors = Vec::new();
        reserve(&mut donors, moves.len());
        for (source, destination) in moves {
            staged.extend_from_slice(&self.lanes[source.clone()]);
            if destination.is_empty() {
                continue;
            }
            donors.push((
                self.facts.initialized.project(source),
                self.facts.foreign.project(source),
                stage_fragments(&self.facts.fragments, source),
                destination.clone(),
            ));
        }
        let mut start = 0;
        for (_, destination) in moves {
            let end = start + destination.len();
            self.lanes[destination.clone()].copy_from_slice(&staged[start..end]);
            start = end;
        }
        let mut retired = Vec::new();
        for (initialized, foreign, fragments, destination) in donors {
            self.facts.initialized.replace(&destination, &initialized);
            self.facts.foreign.replace(&destination, &foreign);
            replace_fragments(&mut self.facts.fragments, &destination, fragments)
                .append_to(&mut retired);
        }
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }

    /// Apply replacements, then parallel moves that read the replaced state,
    /// committing their bytes and metadata together.
    pub fn replace_and_parallel_move(
        &mut self,
        replacements: &[(Range<usize>, &Self)],
        moves: &[(Range<usize>, Range<usize>)],
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        let prepared = self.prepare_replace_and_parallel_move(replacements, moves)?;
        Ok(prepared.commit())
    }

    /// Stage replacements and parallel moves without changing this owner.
    pub fn prepare_replace_and_parallel_move(
        &mut self,
        replacements: &[(Range<usize>, &Self)],
        moves: &[(Range<usize>, Range<usize>)],
    ) -> Result<PreparedRepresentationEdit<'_, R>, RepresentationError> {
        let mut staged_len = 0usize;
        let mut writes_len = 0usize;
        for (destination, source) in replacements {
            check(destination, self.len())?;
            if destination.len() != source.len() {
                return Err(RepresentationError::Length);
            }
            staged_len = staged_len
                .checked_add(source.len())
                .ok_or(RepresentationError::Range)?;
        }
        writes_len = writes_len
            .checked_add(replacements.len())
            .ok_or(RepresentationError::Range)?;

        let mut destinations = Vec::new();
        reserve(&mut destinations, moves.len());
        for (source, destination) in moves {
            check(source, self.len())?;
            check(destination, self.len())?;
            if source.len() != destination.len() {
                return Err(RepresentationError::Length);
            }
            if !destination.is_empty() {
                destinations.push(destination.clone());
            }
            staged_len = staged_len
                .checked_add(source.len())
                .ok_or(RepresentationError::Range)?;
        }
        writes_len = writes_len
            .checked_add(moves.len())
            .ok_or(RepresentationError::Range)?;
        destinations.sort_unstable_by_key(|range| range.start);
        if destinations
            .array_windows()
            .any(|[first, second]| first.end > second.start)
        {
            return Err(RepresentationError::OverlappingDestinations);
        }

        check_extent(staged_len)?;
        let mut staged = Vec::new();
        reserve(&mut staged, staged_len);
        let mut writes = Vec::new();
        reserve(&mut writes, writes_len);
        let mut next_facts = self.facts.clone_facts();
        for (destination, source) in replacements {
            if destination.is_empty() {
                continue;
            }
            drop(next_facts.replace_from(destination.clone(), &source.facts, 0..source.len()));

            let staged_start = staged.len();
            staged.extend_from_slice(&source.lanes);
            writes.push(PreparedLaneWrite {
                destination: destination.clone(),
                staged: staged_start..staged.len(),
            });
        }

        let mut donors = Vec::new();
        reserve(&mut donors, moves.len());
        for (source, destination) in moves {
            let staged_start = staged.len();
            staged.extend_from_slice(&self.lanes[source.clone()]);
            for (replacement, value) in replacements {
                let Some(overlap) = intersect(source, replacement) else {
                    continue;
                };
                let destination_start = staged_start + overlap.start - source.start;
                let source_start = overlap.start - replacement.start;
                let length = overlap.len();
                staged[destination_start..destination_start + length]
                    .copy_from_slice(&value.lanes[source_start..source_start + length]);
            }
            if !destination.is_empty() {
                donors.push((
                    next_facts.initialized.project(source),
                    next_facts.foreign.project(source),
                    stage_fragments(&next_facts.fragments, source),
                    destination.clone(),
                ));
            }
            writes.push(PreparedLaneWrite {
                destination: destination.clone(),
                staged: staged_start..staged.len(),
            });
        }

        for (initialized, foreign, fragments, destination) in donors {
            next_facts.initialized.replace(&destination, &initialized);
            next_facts.foreign.replace(&destination, &foreign);
            drop(replace_fragments(
                &mut next_facts.fragments,
                &destination,
                fragments,
            ));
        }

        Ok(PreparedRepresentationEdit {
            destination: self,
            lanes: staged,
            writes,
            facts: next_facts,
        })
    }
}
