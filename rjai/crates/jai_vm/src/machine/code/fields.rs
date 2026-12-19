//! Representation-preserving reads of admitted Compiler record fields.
//!
//! Managed pointers retain allocation generations and initialization facts.
//! Native leaves use the existing typed ABI initialization boundary; padding
//! and inactive payloads are never promoted merely by copying a record.

use jai_memory::Representation;
use jai_semantic_model::{Type, TypeId};

use super::super::exec::ResolvedPlace;
use super::super::{Fault, Image, Machine, ReferenceInterpretation};

pub(super) struct FieldValue {
    pub(super) ty: TypeId,
    pub(super) value: Representation<ReferenceInterpretation>,
}

impl FieldValue {
    /// Follow an ordinary record pointer, preserving the memory owner's tags.
    ///
    /// # Safety
    /// A pointer field and its complete typed pointee must be live, synchronized
    /// and initialized at its active data fields for this synchronous capture.
    pub(super) unsafe fn pointee(
        &self,
        machine: &mut Machine,
        image: &Image<'_>,
    ) -> Result<Option<Self>, Fault> {
        let Some(Type::Pointer { pointee, .. }) = super::super::decode::resolved(image, self.ty)
        else {
            return Ok(None);
        };
        let ty = *pointee;
        // SAFETY: the caller supplies the active pointer and its typed backing.
        let pointer = unsafe { self.pointer(image)? }
            .ok_or_else(|| Fault::new("Code note list contains a null record"))?;
        let size = machine.size_of(image, ty)? as usize;
        Ok(Some(Self {
            ty,
            value: pointer.read(&machine.memory, size)?,
        }))
    }

    pub(super) fn field(
        &self,
        machine: &mut Machine,
        image: &Image<'_>,
        name: &str,
    ) -> Result<Self, Fault> {
        let (_, offset, ty) = machine
            .named_fields(image, self.ty)?
            .into_iter()
            .find(|(candidate, ..)| candidate == name)
            .ok_or_else(|| Fault::new(format!("canonical Code value has no field {name}")))?;
        let ty = ty.ok_or_else(|| Fault::new(format!("Code field {name} has no semantic type")))?;
        let size = machine.size_of(image, ty)? as usize;
        Ok(Self {
            ty,
            value: self
                .value
                .project(offset..offset + size)
                .map_err(|error| Fault::new(error.to_string()))?,
        })
    }

    /// # Safety
    /// Foreign lanes must be initialized data of the live, synchronized
    /// scalar or enum field, never aggregate padding or an inactive member.
    pub(super) unsafe fn integer(&self) -> Result<u64, Fault> {
        let mut value = [0; 8];
        let output = value
            .get_mut(..self.value.len())
            .ok_or_else(|| Fault::new("Code scalar exceeds its canonical integer width"))?;
        // SAFETY: the caller supplies the initialized native scalar lanes.
        let bytes = unsafe { self.value.typed_bytes(0..self.value.len()) }
            .map_err(|error| Fault::new(error.to_string()))?;
        output.copy_from_slice(bytes);
        Ok(u64::from_le_bytes(value))
    }

    /// # Safety
    /// This must name an initialized live data pointer under the source/native
    /// Compiler ABI, whose pointee outlives the synchronous capture.
    pub(super) unsafe fn pointer(&self, image: &Image<'_>) -> Result<Option<ResolvedPlace>, Fault> {
        let mut value = self
            .value
            .project(0..self.value.len())
            .map_err(|error| Fault::new(error.to_string()))?;
        // SAFETY: exactly the caller-proved pointer leaf is promoted.
        unsafe {
            super::super::foreign_values::mark_foreign_data_fields(image, self.ty, &mut value)?
        };
        let bytes = value
            .initialized_bytes(0..8)
            .map_err(crate::machine::memory::representation_fault)?;
        if bytes == [0; 8] {
            return Ok(None);
        }
        ResolvedPlace::from_pointer(&value).map(Some)
    }

    /// # Safety
    /// Active `data`/`count` fields and every selected element must be live,
    /// initialized and synchronized under the Compiler ABI for this capture.
    pub(super) unsafe fn elements(
        &self,
        machine: &mut Machine,
        image: &Image<'_>,
    ) -> Result<Vec<Self>, Fault> {
        let (element, fixed) = match super::super::decode::resolved(image, self.ty) {
            Some(Type::ArrayView { element } | Type::ResizableArray { element }) => {
                (*element, None)
            },
            Some(Type::FixedArray { element, length }) => (*element, Some(*length)),
            _ => return Err(Fault::new("a Code child list has a non-array layout")),
        };
        let stride = machine.size_of(image, element)?;
        let alignment = {
            let mut layouts = machine.layouts(image);
            let id = layouts
                .layout_of(image.types, image.aggregates, element, image.target)
                .map_err(Fault::layout)?;
            layouts
                .get(id)
                .ok_or_else(|| Fault::new("Code child layout disappeared"))?
                .align
        };
        let (pointer, count) = if let Some(count) = fixed {
            (None, count)
        } else {
            let (data, count) = machine.descriptor_fields(image, self.ty)?;
            let word = |offset: usize| -> Result<_, Fault> {
                let mut lane = self
                    .value
                    .project(offset..offset + 8)
                    .map_err(|error| Fault::new(error.to_string()))?;
                // SAFETY: exactly one active descriptor word is selected.
                unsafe { lane.initialize_typed_bytes(0..8) }
                    .map_err(|error| Fault::new(error.to_string()))?;
                Ok(lane)
            };
            let count = word(count)?;
            let count = crate::machine::constants::descriptor_extent(&count, 0)
                .map_err(crate::machine::constants::DescriptorExtentError::into_fault)?;
            let data = word(data)?;
            let pointer = if data
                .initialized_bytes(0..8)
                .map_err(crate::machine::memory::representation_fault)?
                == [0; 8]
            {
                None
            } else {
                Some(ResolvedPlace::from_pointer(&data)?)
            };
            (pointer, count)
        };
        let extent = stride
            .checked_mul(count)
            .ok_or_else(|| Fault::new("Code child-list extent overflows"))?;
        if fixed.is_none() && count != 0 && pointer.is_none() {
            return Err(Fault::new("a nonempty Code child list has null data"));
        }
        if let Some(ResolvedPlace::Storage(reference)) = &pointer {
            reference.validate_view_extent(machine.memory.domain(), extent, alignment)?;
        }
        let mut values = Vec::new();
        jai_memory::metadata_allocation(values.try_reserve(
            usize::try_from(count).map_err(|_| Fault::new("Code child count exceeds this host"))?,
        ));
        for index in 0..count {
            let offset = index
                .checked_mul(stride)
                .ok_or_else(|| Fault::new("Code child offset overflows"))?;
            let value = if fixed.is_some() {
                let start = usize::try_from(offset)
                    .map_err(|_| Fault::new("Code child offset exceeds this host"))?;
                let size = usize::try_from(stride)
                    .map_err(|_| Fault::new("Code child size exceeds this host"))?;
                self.value
                    .project(
                        start
                            ..start
                                .checked_add(size)
                                .ok_or_else(|| Fault::new("Code child range overflows"))?,
                    )
                    .map_err(|error| Fault::new(error.to_string()))?
            } else {
                pointer
                    .as_ref()
                    .expect("nonempty list has data")
                    .clone()
                    .offset(i128::from(offset))?
                    .read(&machine.memory, stride as usize)?
            };
            values.push(Self { ty: element, value });
        }
        Ok(values)
    }

    /// # Safety
    /// The string's active descriptor fields and its counted byte range must
    /// be initialized, live and synchronized for this capture.
    pub(super) unsafe fn text(
        &self,
        machine: &mut Machine,
        image: &Image<'_>,
    ) -> Result<Vec<u8>, Fault> {
        let mut value = self
            .value
            .project(0..self.value.len())
            .map_err(|error| Fault::new(error.to_string()))?;
        // SAFETY: a string has only its two active physical descriptor fields;
        // the caller proves their initialization independently of padding.
        unsafe {
            super::super::foreign_values::mark_foreign_data_fields(image, self.ty, &mut value)?
        };
        machine.read_text_representation(image, self.ty, &value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_text_reads_mixed_bytes_but_not_private_holes() {
        crate::machine::placement_tests::with_compiler_records(|image, _| {
            let mut machine = Machine::new().unwrap();
            let ty = image
                .types
                .find(&Type::Primitive(jai_semantic_model::PrimitiveType::String))
                .unwrap();
            let (ptr, count) = machine.descriptor_fields(image, ty).unwrap();
            let storage = machine.memory.allocate(3, 1).unwrap();
            let mut value = Representation::initialized(&[0; 16]).unwrap();
            drop(
                value
                    .replace(
                        ptr..ptr + 8,
                        &storage.reference.pointer_representation(),
                        0..8,
                    )
                    .unwrap(),
            );
            drop(
                value
                    .write_initialized(count..count + 8, &3_i64.to_le_bytes())
                    .unwrap(),
            );
            // The high byte of the count arrived through an opaque native copy.
            let high = Representation::foreign_opaque(&[std::mem::MaybeUninit::new(0)]).unwrap();
            drop(value.replace(count + 7..count + 8, &high, 0..1).unwrap());
            let field = FieldValue { ty, value };
            let mut payload = Representation::uninitialized(3).unwrap();
            let native =
                Representation::foreign_opaque(&[std::mem::MaybeUninit::new(b'b')]).unwrap();
            drop(payload.write_initialized(0..1, b"a").unwrap());
            drop(payload.replace(1..2, &native, 0..1).unwrap());
            machine
                .memory
                .domain()
                .write_reference(&storage.reference, &payload)
                .unwrap();
            // SAFETY: the live descriptor and its only native byte are initialized;
            // the private third byte is checked by the VM before observation.
            assert!(unsafe { field.text(&mut machine, image) }.is_err());
            drop(payload.write_initialized(2..3, b"c").unwrap());
            machine
                .memory
                .domain()
                .write_reference(&storage.reference, &payload)
                .unwrap();
            // SAFETY: all three live bytes are now initialized.
            assert_eq!(unsafe { field.text(&mut machine, image) }.unwrap(), b"abc");
        });
    }
}
