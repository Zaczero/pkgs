use jai_semantic_model::{ArrayViewOriginKey, LayoutStore, Type};

use super::*;

/// A typed view read under its original memory and executable custody.
#[derive(Clone, Debug)]
pub struct OwnedArrayView {
    original: Arc<OwnedReadProjection>,
    pub(super) data: Option<StorageReference>,
    count: u64,
    element: TypeId,
    stride: u64,
}

pub(super) fn check_parent(
    reference: &StorageReference,
    size: u64,
    stride: u64,
    count: u64,
) -> Result<(), Fault> {
    match reference.value_key().view_origin {
        Some(ArrayViewOriginKey::Interval {
            start,
            element_size,
            length,
        }) => {
            let byte_length = length
                .checked_mul(element_size)
                .ok_or_else(|| Fault::new("array-view parent extent overflows"))?;
            let selected = reference.value_key().displacement;
            let end = selected
                .checked_add(i128::from(size))
                .ok_or_else(|| Fault::new("array-view end overflows"))?;
            let parent_end = start
                .checked_add(i128::from(byte_length))
                .ok_or_else(|| Fault::new("array-view parent end overflows"))?;
            if selected < start
                || end > parent_end
                || stride == 0 && element_size == 0 && count > length
            {
                return Err(Fault::new(
                    "selected array view bounds exceed its originating parent",
                ));
            }
        },
        Some(ArrayViewOriginKey::OutsideParent) => {
            return Err(Fault::new(
                "selected array view bounds exceed its originating parent",
            ));
        },
        None => {},
    }
    Ok(())
}

impl OwnedReadProjection {
    fn array_descriptor(&self) -> Result<(TypeId, u64, usize), Fault> {
        let image = self.image();
        let Some(Type::ArrayView { element }) = crate::machine::decode::resolved(&image, self.ty)
        else {
            return Err(Fault::new("retained value is not an array view"));
        };
        let element = *element;
        let (data_offset, count_offset) =
            crate::machine::constants::builtin_descriptor_fields(&image);
        let count = crate::machine::constants::descriptor_extent(&self.value, count_offset)
            .map_err(crate::machine::constants::DescriptorExtentError::into_fault)?;
        Ok((element, count, data_offset))
    }

    pub fn array_view_count(&self) -> Result<u64, Fault> {
        self.array_descriptor().map(|(_, count, _)| count)
    }

    /// `None` means that the pointer has no authenticated selected-view origin;
    /// it does not prohibit ordinary pointer access through its existing owner.
    pub fn array_view(&self) -> Result<Option<OwnedArrayView>, Fault> {
        let (element, count, data_offset) = self.array_descriptor()?;
        let data = match memory::interpreted_reference(&self.value, data_offset..data_offset + 8)
            .map_err(memory::representation_fault)?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) => {
                if reference.value_key().view_origin.is_none() && count != 0 {
                    return Ok(None);
                }
                Some(reference)
            },
            ReferenceObservation::Absent if count == 0 => None,
            ReferenceObservation::Complete(_) if count == 0 => None,
            ReferenceObservation::Complete(ReferenceInterpretation::NativePointer)
            | ReferenceObservation::Complete(ReferenceInterpretation::OpaqueAddress)
            | ReferenceObservation::Absent => return Ok(None),
            _ => {
                return Err(Fault::new(
                    "array-view data pointer has no complete retained storage authority",
                ));
            },
        };
        self.checked_view(element, count, data, &mut LayoutStore::new())
            .map(Some)
    }

    fn checked_view(
        &self,
        element: TypeId,
        count: u64,
        data: Option<&StorageReference>,
        layouts: &mut LayoutStore,
    ) -> Result<OwnedArrayView, Fault> {
        let image = self.image();
        let id = layouts
            .layout_of(image.types, image.aggregates, element, image.target)
            .map_err(Fault::layout)?;
        let layout = layouts.get(id).expect("computed array element layout");
        let stride = layout.size;
        if let Some(storage) = data {
            let size = count
                .checked_mul(stride)
                .ok_or_else(|| Fault::new("array-view byte extent overflows"))?;
            check_parent(storage, size, stride, count)?;
            self.memory
                .with_owner(|owner| storage.validate_view_extent(owner, size, layout.align))?;
        }
        Ok(OwnedArrayView {
            original: Arc::new(self.clone()),
            element,
            count,
            stride,
            data: data.cloned(),
        })
    }

    /// Structural copies also admit unselected backing (e.g. literal storage).
    /// A narrower parent still constrains the observation. No raw address
    /// fallback: a nonempty payload needs its original live allocation.
    pub(in crate::machine) fn snapshot_view(
        &self,
        layouts: &mut LayoutStore,
    ) -> Result<OwnedArrayView, Fault> {
        let (element, count, data) = self.array_descriptor()?;
        let storage = if count == 0 {
            self.empty_compiler_storage(element, data)?
        } else {
            Some(
                crate::machine::constants::DataPointerSlot::decode(&self.value, data)?
                    .storage()
                    .ok_or_else(|| Fault::new("returned descriptor lacks retained backing"))?,
            )
        };
        self.checked_view(element, count, storage, layouts)
    }

    // Empty ordinary views never use their pointer, even for an expired
    // allocation. Compiler byte views retain address identity. Reconstruct
    // complete equivalent donors exactly as for a nonempty data pointer.
    fn empty_compiler_storage(
        &self,
        element: TypeId,
        data: usize,
    ) -> Result<Option<&StorageReference>, Fault> {
        let range = data..data + 8;
        if matches!(
            self.image().types.get(element),
            Some(Type::Primitive(jai_semantic_model::PrimitiveType::U8))
        ) && self
            .value
            .initialization_state(range.clone())
            .map_err(memory::representation_fault)?
            == jai_memory::InitializationState::Initialized
            && let ReferenceObservation::Complete(ReferenceInterpretation::Storage(r)) =
                memory::interpreted_reference(&self.value, range)
                    .map_err(memory::representation_fault)?
            && self
                .memory
                .with_owner(|owner| r.is_compiler_storage(owner))?
        {
            return Ok(
                crate::machine::constants::DataPointerSlot::decode(&self.value, data)?.storage(),
            );
        }
        Ok(None)
    }
}

impl OwnedArrayView {
    pub fn len(&self) -> u64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// The original registered allocation and byte displacement, when this
    /// checked view refers to Compiler storage issued by the current workspace.
    pub fn compiler_data_target(
        &self,
        workspace: crate::machine::WorkspaceIdentity,
    ) -> Result<Option<(String, u64)>, Fault> {
        let Some(reference) = &self.data else {
            return Ok(None);
        };
        self.original.memory.with_owner(|memory| {
            let Some(authority) = reference.compiler_authority(memory)? else {
                return Ok(None);
            };
            let Some(jai_engine::CompilerDataIdentity::Global(handle)) = authority.identity()
            else {
                return Err(Fault::new("array view refers to a Compiler segment token"));
            };
            if !authority.belongs_to_store_identity(workspace.store)
                || handle.workspace != workspace.handle
            {
                return Err(Fault::new("foreign Compiler data in returned view"));
            }
            let offset = u64::try_from(reference.value_key().displacement)
                .map_err(|_| Fault::new("invalid Compiler data displacement"))?;
            Ok(Some((jai_engine::global_data_symbol_name(handle), offset)))
        })
    }

    pub fn element_type(&self) -> TypeId {
        self.element
    }

    pub fn element(&self, index: u64) -> Result<Option<OwnedReadProjection>, Fault> {
        if index >= self.count {
            return Ok(None);
        }
        let data = self
            .data
            .as_ref()
            .ok_or_else(|| Fault::new("nonempty view has no storage"))?;
        let offset = index
            .checked_mul(self.stride)
            .ok_or_else(|| Fault::new("array-view element offset overflows"))?;
        let storage = data.offset_bytes(i128::from(offset))?;
        let value = self
            .original
            .memory
            .with_owner(|owner| owner.read_reference(&storage, self.stride))?;
        Ok(Some(OwnedReadProjection {
            value: Arc::new(value),
            memory: self.original.memory.clone(),
            image: Arc::clone(&self.original.image),
            ty: self.element,
            machine: self.original.machine,
            source: Arc::new(ProjectionSource::StoredElement {
                original: Arc::clone(&self.original),
                storage,
            }),
        }))
    }
}
