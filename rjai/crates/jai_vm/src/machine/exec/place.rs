//! Resolving an address from the stable operands of a place [`Recipe`].

use jai_memory::{ReferenceObservation, Representation};

use super::slots::{read_int, read_u64, write_u64};
use super::{Slot, SlotWindow};
use crate::machine::binder_inputs::{GlobalInitializerRequired, ReadInterrupt};
use crate::machine::decode::{Recipe, Root, Step, Width};
use crate::machine::memory::StorageReference;
use crate::machine::{Fault, ReferenceInterpretation};

/// Whether a whole-word index carries an address. Displacing a
/// numeric absolute pointer by such a word yields a process-local opaque
/// address; a tracked base keeps its allocation, whose bounds still govern
/// access and publication, and a native base stays native. Place resolution
/// and typed pointer arithmetic both decide through this predicate.
pub(super) fn displaces_by_address(
    slots: &SlotWindow<'_>,
    index: Slot,
    width: Width,
    stride: u64,
) -> Result<bool, Fault> {
    Ok(width.bits == 64 && stride != 0 && slots.carries_address(index)?)
}

/// Layout limits govern access, not what the pointer can be used to publish.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::machine) enum RawOrigin {
    Absolute,
    Native,
    Opaque,
}

impl RawOrigin {
    /// Classify an address word that carries no reference interpretation.
    ///
    /// Native lane facts decide before any displacement rule applies: wholly
    /// native bytes are a native pointer, partly native bytes are opaque, and
    /// VM-produced bytes are a plain number unless they were loaded from
    /// native storage. Only that plain `Absolute` origin may later become
    /// `Opaque` when displaced by an address-carrying word; a native base
    /// stays native.
    pub(in crate::machine) fn unreferenced(
        wholly_native: bool,
        partly_native: bool,
        native_storage: bool,
    ) -> Self {
        if wholly_native {
            Self::Native
        } else if partly_native {
            Self::Opaque
        } else if native_storage {
            Self::Native
        } else {
            Self::Absolute
        }
    }

    /// [`RawOrigin::unreferenced`] for an uninterpreted pointer-width slot.
    pub(super) fn of_slot(slots: &SlotWindow<'_>, slot: Slot) -> Result<Self, Fault> {
        Ok(Self::unreferenced(
            slots.is_foreign_origin(slot, 8)?,
            slots.has_foreign_origin(slot, 8)?,
            false,
        ))
    }
}

#[derive(Clone)]
pub(in crate::machine) enum ResolvedPlace {
    Storage(StorageReference),
    Raw(u64, RawOrigin, Option<std::sync::Arc<str>>),
    Channel(super::memory::ChannelPlace),
}

impl ResolvedPlace {
    pub(super) fn native_storage(&self) -> bool {
        matches!(self, Self::Raw(_, RawOrigin::Native, _))
    }

    /// Retained native pointers can outlive a call; a zero current-use count
    /// does not establish that an exposed allocation became private again.
    pub(in crate::machine) fn may_be_native_visible(&self, memory: &super::memory::Memory) -> bool {
        match self {
            Self::Storage(reference) => reference.foreign_writable(memory.domain()),
            Self::Raw(_, RawOrigin::Native, _) | Self::Channel(_) => true,
            Self::Raw(address, ..) => memory
                .storage_reference(*address)
                .is_none_or(|reference| reference.foreign_writable(memory.domain())),
        }
    }

    /// Interpret a typed data pointer while preserving managed allocation
    /// provenance. Native/raw pointers retain the ordinary Jai access contract.
    pub(in crate::machine) fn from_pointer(
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<Self, Fault> {
        let bytes = value
            .initialized_array(0)
            .map_err(crate::machine::memory::representation_fault)?;
        let address = u64::from_le_bytes(*bytes);
        match crate::machine::memory::interpreted_reference(value, 0..8)
            .map_err(|error| Fault::new(error.to_string()))?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) => {
                Ok(Self::Storage(reference.clone()))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::Reflection(reference)) => {
                Ok(Self::Storage(reference.storage.clone()))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::Type(reference)) => {
                Ok(Self::Storage(reference.storage.clone()))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::NativePointer) => {
                Ok(Self::Raw(address, RawOrigin::Native, None))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::OpaqueAddress) => {
                Ok(Self::Raw(address, RawOrigin::Opaque, None))
            },
            ReferenceObservation::Absent => Ok(Self::Raw(
                address,
                RawOrigin::unreferenced(
                    value
                        .is_foreign_origin(0..8)
                        .map_err(|error| Fault::new(error.to_string()))?,
                    value
                        .has_foreign_origin(0..8)
                        .map_err(|error| Fault::new(error.to_string()))?,
                    false,
                ),
                None,
            )),
            ReferenceObservation::Complete(_) => Err(Fault::new(
                "a Code_Node argument requires a data pointer, not a Code or procedure value",
            )),
            ReferenceObservation::Incomplete | ReferenceObservation::Mixed => Err(Fault::new(
                "a Code_Node argument has incomplete or mixed pointer provenance",
            )),
        }
    }

    pub(in crate::machine) fn pending_global(
        &self,
        memory: &super::memory::Memory,
        size: usize,
    ) -> Result<Option<GlobalInitializerRequired>, Fault> {
        let reference = match self {
            Self::Storage(reference) => Some(reference.clone()),
            Self::Channel(_) => None,
            Self::Raw(address, ..) => memory.storage_reference(*address),
        };
        let Some(reference) = reference else {
            return Ok(None);
        };
        Ok(memory
            .pending_global_access(&reference, size)?
            .map(|(key, ticket, allocation)| GlobalInitializerRequired {
                key,
                ticket,
                allocation,
            }))
    }

    pub(in crate::machine) fn read_input(
        &self,
        memory: &super::memory::Memory,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, ReadInterrupt> {
        match self.load_input(memory, size, false)? {
            super::memory::Loaded::Value(value) => Ok(value),
            super::memory::Loaded::Plain(_) => unreachable!("rich read requested"),
        }
    }

    pub(super) fn load_input(
        &self,
        memory: &super::memory::Memory,
        size: usize,
        scalar: bool,
    ) -> Result<super::memory::Loaded, ReadInterrupt> {
        match self {
            Self::Storage(reference) => memory.read_input_region(reference, size, scalar),
            Self::Channel(place) => Ok(super::memory::Loaded::Value(place.read(memory, size)?)),
            Self::Raw(_, _, Some(reason)) => Err(Fault::new(reason.to_string()).into()),
            Self::Raw(address, _, None) => {
                if let Some(reference) = memory.storage_reference(*address) {
                    return memory.read_input_region(&reference, size, scalar);
                }
                // SAFETY: an external raw place carries the Jai caller's live,
                // synchronized native storage obligation; no lane is initialized here.
                Ok(super::memory::Loaded::Value(unsafe {
                    memory.read_pointer_representation(*address, size)?
                }))
            },
        }
    }

    /// Store the pointer value, not the pointee. A later typed access applies
    /// its own layout requirements to native pointers.
    pub(in crate::machine) fn put_pointer(
        self,
        slots: &mut SlotWindow<'_>,
        dst: Slot,
    ) -> Result<(), Fault> {
        match self {
            Self::Storage(reference) => slots.write_reference(dst, reference),
            Self::Raw(address, RawOrigin::Native, _) => {
                slots.write_interpretation(dst, address, ReferenceInterpretation::NativePointer)
            },
            Self::Raw(address, RawOrigin::Absolute, _) => write_u64(slots, dst, address),
            Self::Raw(_, RawOrigin::Opaque, _) | Self::Channel(_) => slots.write_interpretation(
                dst,
                self.address(),
                ReferenceInterpretation::OpaqueAddress,
            ),
        }
    }

    pub(in crate::machine) fn address(&self) -> u64 {
        match self {
            Self::Storage(reference) => reference.address(),
            Self::Channel(place) => place.address,
            Self::Raw(address, ..) => *address,
        }
    }
    pub(in crate::machine) fn offset(self, displacement: i128) -> Result<Self, Fault> {
        match self {
            Self::Storage(reference) => Ok(Self::Storage(reference.offset_bytes(displacement)?)),
            Self::Channel(mut place) => {
                place.address = i128::from(place.address).wrapping_add(displacement) as u64;
                Ok(Self::Channel(place))
            },
            Self::Raw(_, _, Some(reason)) if displacement != 0 => {
                Err(Fault::new(reason.to_string()))
            },
            Self::Raw(address, origin, restriction) => Ok(Self::Raw(
                i128::from(address).wrapping_add(displacement) as u64,
                origin,
                restriction,
            )),
        }
    }
    pub(in crate::machine) fn read(
        &self,
        memory: &super::memory::Memory,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        match self {
            Self::Storage(reference) => memory.domain().read_reference(reference, size as u64),
            Self::Channel(place) => place.read(memory, size),
            Self::Raw(_, _, Some(reason)) => Err(Fault::new(reason.to_string())),
            Self::Raw(address, _, None) => {
                // SAFETY: the source/native pointer contract supplies the readable
                // extent and lifetime, and excludes concurrent native writes.
                unsafe { memory.read_pointer_representation(*address, size) }
            },
        }
    }
    pub(super) fn fill_initialized(
        &self,
        memory: &super::memory::Memory,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        match self {
            Self::Storage(reference) => memory.fill_reference(reference, size, byte),
            Self::Channel(place) => place.fill(memory, size, byte),
            Self::Raw(_, _, Some(reason)) => Err(Fault::new(reason.to_string())),
            Self::Raw(address, _, None) => {
                // SAFETY: the raw place supplies the writable extent and native synchronization.
                unsafe { memory.fill_pointer(*address, size, byte) }
            },
        }
    }

    pub(in crate::machine) fn write(
        &self,
        memory: &super::memory::Memory,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        match self {
            Self::Storage(reference) => memory.domain().write_reference(reference, value),
            Self::Channel(place) => place.write(memory, value),
            Self::Raw(_, _, Some(reason)) => Err(Fault::new(reason.to_string())),
            Self::Raw(address, _, None) => {
                // SAFETY: the source/native pointer contract supplies the writable
                // extent, lifetime and exclusion. The value is a detached snapshot.
                unsafe { memory.write_pointer_representation(*address, value) }
            },
        }
    }
    pub(super) fn load_pointer(
        &self,
        memory: &super::memory::Memory,
    ) -> Result<Self, ReadInterrupt> {
        // SAFETY: the place recipe selects an initialized, typed pointer field.
        let value = unsafe { self.load_scalar(memory, 8) }?;
        let bytes = value
            .initialized_array(0)
            .map_err(crate::machine::memory::representation_fault)?;
        let address = u64::from_le_bytes(*bytes);
        match crate::machine::memory::interpreted_reference(&value, 0..8)
            .map_err(|error| Fault::new(error.to_string()))?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) => {
                Ok(Self::Storage(reference.clone()))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::Reflection(reference)) => {
                Ok(Self::Storage(reference.storage.clone()))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::Type(reference)) => {
                Ok(Self::Storage(reference.storage.clone()))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::NativePointer) => {
                Ok(Self::Raw(address, RawOrigin::Native, None))
            },
            ReferenceObservation::Complete(ReferenceInterpretation::OpaqueAddress) => {
                Ok(Self::Raw(address, RawOrigin::Opaque, None))
            },
            ReferenceObservation::Complete(
                ReferenceInterpretation::Procedure(_)
                | ReferenceInterpretation::UnavailableProcedure(_)
                | ReferenceInterpretation::ForeignProcedure(_),
            ) => Err(Fault::new("a procedure reference cannot be used as a data place").into()),
            ReferenceObservation::Complete(ReferenceInterpretation::Code(_)) => {
                Ok(Self::Raw(address, RawOrigin::Opaque, None))
            },
            ReferenceObservation::Absent => {
                let origin = RawOrigin::unreferenced(
                    value
                        .is_foreign_origin(0..8)
                        .map_err(|error| Fault::new(error.to_string()))?,
                    value
                        .has_foreign_origin(0..8)
                        .map_err(|error| Fault::new(error.to_string()))?,
                    self.native_storage(),
                );
                Ok(Self::Raw(address, origin, None))
            },
            ReferenceObservation::Incomplete | ReferenceObservation::Mixed => {
                Err(Fault::new("a place contains an incomplete or mixed storage reference").into())
            },
        }
    }

    /// Read the actual count of a string or array descriptor for an operation
    /// that consumes the descriptor (as opposed to inspecting pointer metadata).
    pub(super) fn load_descriptor_count(
        &self,
        memory: &super::memory::Memory,
    ) -> Result<i64, ReadInterrupt> {
        let mut value = match self.load_input(memory, 8, true)? {
            super::memory::Loaded::Plain(bytes) => {
                return Ok(i64::from_le_bytes(
                    bytes[..8].try_into().expect("count width"),
                ));
            },
            super::memory::Loaded::Value(value) => value,
        };
        // SAFETY: the descriptor layout selects the initialized s64 count
        // field, not an aggregate or arbitrary bytes at the pointer.
        unsafe { initialize_loaded_scalar(&mut value) }?;
        let bytes = value
            .initialized_array(0)
            .map_err(crate::machine::memory::representation_fault)?;
        Ok(i64::from_le_bytes(*bytes))
    }

    /// # Safety
    /// The place must select a typed scalar field, with the same initialization
    /// and synchronization requirements as [`initialize_loaded_scalar`].
    unsafe fn load_scalar(
        &self,
        memory: &super::memory::Memory,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, ReadInterrupt> {
        let mut value = self.read_input(memory, size)?;
        // SAFETY: the caller selects a typed scalar, and read_input established
        // that the selected storage is available.
        unsafe { initialize_loaded_scalar(&mut value) }?;
        Ok(value)
    }
}

/// Apply the typed read contract to a scalar freshly loaded from a place.
/// Private lanes retain their existing initialization facts, even in a mixed word.
///
/// # Safety
/// If the value came from foreign-writable storage, it must be a live,
/// initialized, synchronized scalar (no aggregate padding).
pub(super) unsafe fn initialize_loaded_scalar(
    value: &mut Representation<ReferenceInterpretation>,
) -> Result<(), Fault> {
    // SAFETY: the caller proved the native lanes of this exact scalar.
    unsafe { value.initialize_foreign_lanes(0..value.len()) }
        .map_err(|error| Fault::new(error.to_string()))
}

// Address calculation does not read the pointee or suspend.
pub(in crate::machine) fn resolve(
    memory: &super::memory::Memory,
    slots: &SlotWindow<'_>,
    stack: &[StorageReference],
    regions: &[StorageReference],
    frames: &[StorageReference],
    recipe: &Recipe,
) -> Result<ResolvedPlace, Fault> {
    let native_place = |address: u64, origin: RawOrigin| {
        if origin == RawOrigin::Native
            && let Some(reference) = memory.domain().native_pointer_reference(address, frames)
        {
            ResolvedPlace::Storage(reference)
        } else {
            let restriction = recipe.native_layout.as_ref().and_then(|layout| {
                layout
                    .representation_difference
                    .as_ref()
                    .map(|difference| {
                        format!(
                            "host pointer cannot be accessed with the source layout: {difference}"
                        )
                    })
                    .or_else(|| {
                        (!address.is_multiple_of(layout.host_alignment)).then(|| {
                            format!(
                                "host pointer access requires alignment {}",
                                layout.host_alignment
                            )
                        })
                    })
            });
            ResolvedPlace::Raw(address, origin, restriction.map(Into::into))
        }
    };
    let mut address = match &recipe.root {
        Root::Private(_) => return Err(Fault::new("a private local cannot be addressed")),
        Root::Frame(index) => ResolvedPlace::Storage(stack[*index].clone()),
        Root::Region(index) => ResolvedPlace::Storage(regions[*index].clone()),
        Root::UnboundExternal(name) => {
            return Err(Fault::foreign_library(format!(
                "external global `{name}` needs an explicit library for compile-time access"
            )));
        },
        Root::External(data) => {
            let binding = data
                .binding
                .get()
                .expect("external root prepared before projection");
            native_place(binding.address().as_u64(), RawOrigin::Native)
        },
        Root::Slot(slot) => match slots.interpretation(*slot)? {
            Some(ReferenceInterpretation::Storage(reference)) => {
                ResolvedPlace::Storage(reference.clone())
            },
            Some(ReferenceInterpretation::Reflection(reference)) => {
                ResolvedPlace::Storage(reference.storage.clone())
            },
            Some(ReferenceInterpretation::Type(reference)) => {
                ResolvedPlace::Storage(reference.storage.clone())
            },
            Some(
                ReferenceInterpretation::Procedure(_)
                | ReferenceInterpretation::UnavailableProcedure(_)
                | ReferenceInterpretation::ForeignProcedure(_),
            ) => {
                return Err(Fault::new(
                    "a procedure reference cannot be used as a data place",
                ));
            },
            Some(ReferenceInterpretation::NativePointer) => {
                native_place(read_u64(slots, *slot)?, RawOrigin::Native)
            },
            Some(ReferenceInterpretation::OpaqueAddress) => {
                native_place(read_u64(slots, *slot)?, RawOrigin::Opaque)
            },
            None => native_place(read_u64(slots, *slot)?, RawOrigin::of_slot(slots, *slot)?),
            Some(ReferenceInterpretation::Code(_)) => {
                ResolvedPlace::Raw(read_u64(slots, *slot)?, RawOrigin::Opaque, None)
            },
        },
        Root::Storage(reference) => ResolvedPlace::Storage(reference.clone()),
    };
    for step in &recipe.steps {
        match step {
            Step::DeclaredExtent(size) => {
                if let ResolvedPlace::Storage(reference) = address {
                    address = ResolvedPlace::Storage(reference.declared_extent(*size));
                }
            },
            Step::Offset(_) | Step::Index { .. } => {
                address = address.offset(displacement(step, slots)?)?;
                if let Step::Index {
                    index,
                    width,
                    stride,
                } = step
                    && let ResolvedPlace::Raw(_, origin @ RawOrigin::Absolute, _) = &mut address
                    && displaces_by_address(slots, *index, *width, *stride)?
                {
                    *origin = RawOrigin::Opaque;
                }
            },
        }
    }
    Ok(address)
}

/// A private place needs a displacement from its stack root, never an address.
pub(super) fn private_displacement(recipe: &Recipe, slots: &SlotWindow<'_>) -> Result<i128, Fault> {
    let mut offset = 0_i128;
    for step in &recipe.steps {
        if !matches!(step, Step::DeclaredExtent(_)) {
            offset = offset
                .checked_add(displacement(step, slots)?)
                .ok_or_else(|| Fault::new("a pointer byte displacement overflows"))?;
        }
    }
    Ok(offset)
}

fn displacement(step: &Step, slots: &SlotWindow<'_>) -> Result<i128, Fault> {
    match *step {
        Step::Offset(offset) => Ok(i128::from(offset)),
        Step::Index {
            index,
            width,
            stride,
        } => super::arithmetic::displacement(read_int(slots, index, width)?, width, stride, false),
        Step::DeclaredExtent(_) => unreachable!("an extent carries no displacement"),
    }
}

#[cfg(test)]
mod tests {
    use jai_memory::Representation;
    use jai_semantic_model::{
        AggregateStore, PrimitiveType, Target, TargetSpec, Type, TypeInterner,
    };

    use super::*;
    use crate::machine::Machine;
    use crate::machine::decode::Width;

    #[test]
    fn mixed_scalar_load_defers_unknown_private_lanes_until_use() {
        let mut value = Representation::uninitialized(8).unwrap();
        let native =
            Representation::foreign_opaque(&[std::mem::MaybeUninit::new(0x55); 4]).unwrap();
        drop(value.replace(3..7, &native, 0..4).unwrap());
        drop(value.write_initialized(0..3, &[0; 3]).unwrap());
        // SAFETY: these four native scalar bytes are live and initialized.
        unsafe { initialize_loaded_scalar(&mut value) }.unwrap();
        assert!(value.initialized_bytes(0..8).is_err());
        assert_eq!(value.initialized_bytes(3..7).unwrap(), &[0x55; 4]);
        assert!(!value.has_foreign_origin(0..3).unwrap());
        drop(value.write_initialized(7..8, &[0]).unwrap());
        assert!(value.initialized_bytes(0..8).is_ok());
    }

    fn assert_host_byte(machine: &Machine, place: ResolvedPlace, host: &[u64; 2]) {
        assert_eq!(place.address(), host.as_ptr().addr() as u64);
        let mut value = place.read(&machine.memory, 1).unwrap();
        assert!(value.is_foreign_origin(0..1).unwrap());
        assert!(value.initialized_bytes(0..1).is_err());
        // SAFETY: this is the first byte of the live, fully initialized host
        // word above. As in a typed u8 load, no padding or other lane is read.
        unsafe { value.mark_foreign_initialized(0..1) }.unwrap();
        assert_eq!(value.initialized_bytes(0..1).unwrap(), &[0x78]);
    }

    #[test]
    fn host_storage_requires_the_layout_of_the_actual_typed_access() {
        let mut types = TypeInterner::new();
        let byte = types.intern(Type::Primitive(PrimitiveType::U8));
        let view = types.intern(Type::ArrayView { element: byte });
        let aggregates = AggregateStore::new();
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_int_size(4),
        )
        .unwrap();
        let requirement =
            |ty| jai_ffi::host_storage_layout(&types, &aggregates, &target, ty).unwrap();
        let host = [0x1234_5678_u64, 0];
        let mut storage = Representation::uninitialized(8).unwrap();
        let mut slots = SlotWindow::new(&mut storage, 0..8).unwrap();
        slots
            .write_interpretation(
                0,
                (&raw const host).addr() as u64,
                ReferenceInterpretation::NativePointer,
            )
            .unwrap();
        let machine = Machine::new().unwrap();
        machine.memory.mark_foreign();
        let stack = machine.memory.allocate(8, 8).unwrap();
        let recipe = |ty| Recipe {
            root: Root::Slot(0),
            steps: Vec::new(),
            native_layout: Some(requirement(ty)),
        };
        let typed = resolve(
            &machine.memory,
            &slots,
            &[],
            &[],
            std::slice::from_ref(&stack.reference),
            &recipe(view),
        )
        .unwrap();
        assert!(
            typed
                .read(&machine.memory, 16)
                .unwrap_err()
                .to_string()
                .contains("source layout")
        );
        let bytes = resolve(
            &machine.memory,
            &slots,
            &[],
            &[],
            std::slice::from_ref(&stack.reference),
            &recipe(byte),
        )
        .unwrap();
        assert_host_byte(&machine, bytes, &host);
        slots
            .write_interpretation(
                0,
                (&raw const host).addr() as u64,
                ReferenceInterpretation::OpaqueAddress,
            )
            .unwrap();
        let cast_host = resolve(
            &machine.memory,
            &slots,
            &[],
            &[],
            std::slice::from_ref(&stack.reference),
            &recipe(view),
        )
        .unwrap();
        assert!(cast_host.read(&machine.memory, 16).is_err());
        slots
            .write_interpretation(
                0,
                stack.reference.address(),
                ReferenceInterpretation::OpaqueAddress,
            )
            .unwrap();
        let ambiguous = resolve(
            &machine.memory,
            &slots,
            &[],
            &[],
            std::slice::from_ref(&stack.reference),
            &recipe(byte),
        )
        .unwrap();
        assert!(matches!(
            ambiguous,
            ResolvedPlace::Raw(_, RawOrigin::Opaque, None)
        ));
        ambiguous.put_pointer(&mut slots, 0).unwrap();
        assert!(matches!(
            slots.interpretation(0).unwrap(),
            Some(ReferenceInterpretation::OpaqueAddress)
        ));
    }

    #[test]
    fn descriptor_host_data_uses_the_element_layout() {
        let mut types = TypeInterner::new();
        let byte = types.intern(Type::Primitive(PrimitiveType::U8));
        let view = types.intern(Type::ArrayView { element: byte });
        let aggregates = AggregateStore::new();
        let target = TargetSpec::with_layout(
            Target::HOST,
            TargetSpec::of(Target::HOST).layout().with_int_size(4),
        )
        .unwrap();
        let host = [0x1234_5678_u64, 0];
        let machine = Machine::new().unwrap();
        machine.memory.mark_foreign();
        let stack = machine.memory.allocate(8, 8).unwrap();
        let descriptor = machine.memory.allocate(8, 8).unwrap();
        let mut pointer = Representation::uninitialized(8).unwrap();
        SlotWindow::new(&mut pointer, 0..8)
            .unwrap()
            .write_interpretation(
                0,
                (&raw const host).addr() as u64,
                ReferenceInterpretation::NativePointer,
            )
            .unwrap();
        machine
            .memory
            .write_reference(&descriptor.reference, &pointer)
            .unwrap();
        let mut storage = Representation::uninitialized(16).unwrap();
        let mut slots = SlotWindow::new(&mut storage, 0..16).unwrap();
        ResolvedPlace::Storage(descriptor.reference)
            .load_pointer(&machine.memory)
            .unwrap()
            .put_pointer(&mut slots, 8)
            .unwrap();
        slots.write(0, &0_i64.to_le_bytes()).unwrap();
        let recipe = |ty, stride| Recipe {
            root: Root::Slot(8),
            steps: vec![Step::Index {
                index: 0,
                width: Width {
                    bits: 64,
                    signed: true,
                },
                stride,
            }],
            native_layout: Some(
                jai_ffi::host_storage_layout(&types, &aggregates, &target, ty).unwrap(),
            ),
        };
        let typed = resolve(
            &machine.memory,
            &slots,
            &[],
            &[],
            std::slice::from_ref(&stack.reference),
            &recipe(view, 16),
        )
        .unwrap();
        assert!(typed.read(&machine.memory, 16).is_err());
        let bytes = resolve(
            &machine.memory,
            &slots,
            &[],
            &[],
            std::slice::from_ref(&stack.reference),
            &recipe(byte, 1),
        )
        .unwrap();
        assert_host_byte(&machine, bytes, &host);
    }
}
