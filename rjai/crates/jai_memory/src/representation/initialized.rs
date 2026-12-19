use super::*;

impl<R, B: ByteFacts> StorageRepresentation<R, B> {
    pub fn check_initialized(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<(), RepresentationError> {
        check(&range, extent)?;
        if !self.initialized.covers(&range) {
            return Err(RepresentationError::Uninitialized(range));
        }
        Ok(())
    }

    /// Check only the lanes whose initialization is the VM's responsibility.
    /// This does not authorize a byte read: the caller still needs an independent
    /// initialization guarantee for every native-origin lane, even after a copy.
    pub fn check_private_initialized(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<(), RepresentationError> {
        check(&range, extent)?;
        if !self.initialized.union_covers(&self.foreign, &range) {
            return Err(RepresentationError::Uninitialized(range));
        }
        Ok(())
    }

    /// Expire facts without touching bytes. The allocation owner must have
    /// ended the range's logical lifetime or access extent.
    pub fn forget(
        &mut self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, extent)?;
        if range.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }

        self.initialized.erase(&range);
        self.foreign.erase(&range);
        let retired = replace_fragments(&mut self.fragments, &range, []);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }
}

impl<R> Representation<R> {
    /// Apply the initialized lanes of `source`, preserving their reference
    /// interpretations and leaving all other destination lanes unchanged.
    pub fn overlay_initialized(&mut self, source: &Self) -> Result<(), RepresentationError> {
        if self.len() != source.len() {
            return Err(RepresentationError::Length);
        }
        for range in source.facts.initialized.iter() {
            drop(self.replace(range.clone(), source, range)?);
        }
        Ok(())
    }

    /// Borrow an ordinary scalar or byte window without exposing unknown,
    /// foreign-origin or reference-bearing lanes as plain bytes.
    pub fn plain_bytes(&self, range: Range<usize>) -> Result<Option<&[u8]>, RepresentationError> {
        if !self.facts.is_plain_initialized(range.clone(), self.len())? {
            return Ok(None);
        }
        // SAFETY: the complete range is initialized, proven on the same borrow.
        Ok(Some(unsafe { self.observe_initialized(range) }))
    }

    pub fn initialized_bytes(&self, range: Range<usize>) -> Result<&[u8], RepresentationError> {
        self.facts.check_initialized(range.clone(), self.len())?;
        // SAFETY: only this checked range is observed, and the immutable borrow
        // excludes detached-buffer mutation.
        Ok(unsafe { self.observe_initialized(range) })
    }

    /// Borrow exactly `N` initialized lanes, including at unaligned offsets.
    pub fn initialized_array<const N: usize>(
        &self,
        at: usize,
    ) -> Result<&[u8; N], RepresentationError> {
        let end = at.checked_add(N).ok_or(RepresentationError::Range)?;
        Ok(self
            .initialized_bytes(at..end)?
            .try_into()
            .expect("exact field width"))
    }

    /// Compare the initialized byte values and their positions. Never reads
    /// undefined lanes. Symbolic interpretations and foreign-origin facts are
    /// independent of this comparison.
    pub fn same_initialized_lanes(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self.facts.initialized == other.facts.initialized
            && self.facts.initialized.iter().all(|range| {
                self.initialized_bytes(range.clone())
                    .expect("own initialized range")
                    == other
                        .initialized_bytes(range)
                        .expect("matching initialized range")
            })
    }

    /// Copy initialized lanes into a caller-provided buffer, leaving unknown
    /// lanes unchanged.
    pub fn copy_initialized_bytes(
        &self,
        range: Range<usize>,
        output: &mut [u8],
    ) -> Result<(), RepresentationError> {
        check(&range, self.len())?;
        if range.len() != output.len() {
            return Err(RepresentationError::Length);
        }
        for part in self.facts.initialized.intersections(range.clone()) {
            let destination = part.start - range.start..part.end - range.start;
            output[destination].copy_from_slice(self.initialized_bytes(part)?);
        }
        Ok(())
    }

    pub fn write_initialized(
        &mut self,
        range: Range<usize>,
        bytes: &[u8],
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, self.len())?;
        if range.len() != bytes.len() {
            return Err(RepresentationError::Length);
        }
        if range.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }

        self.lanes[range.clone()].write_copy_of_slice(bytes);
        Ok(self.facts.record_plain(&range))
    }

    /// Fill a detached range, replacing its prior byte and reference facts.
    pub fn fill_initialized(
        &mut self,
        range: Range<usize>,
        byte: u8,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, self.len())?;
        self.lanes[range.clone()].fill(MaybeUninit::new(byte));
        Ok(self.facts.record_plain(&range))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_field_requires_its_exact_initialized_lanes() {
        let value = Representation::<()>::initialized(&[4, 5, 6]).unwrap();
        assert_eq!(value.initialized_array::<2>(1).unwrap(), &[5, 6]);
        assert!(matches!(
            value.initialized_array::<2>(2),
            Err(RepresentationError::Range)
        ));
        assert!(matches!(
            value.initialized_array::<2>(usize::MAX),
            Err(RepresentationError::Range)
        ));
        let mut partial = Representation::<()>::uninitialized(3).unwrap();
        drop(partial.replace(1..2, &value, 1..2).unwrap());
        assert!(matches!(
            partial.initialized_array::<2>(1),
            Err(RepresentationError::Uninitialized(_))
        ));
    }
}
