use std::sync::Arc;

use jai_jir::GlobalKey;
use jai_memory::Representation;
use jai_semantic_model::TypeId;

use super::{
    AllocationLifetime, AllocationValue, Fault, GlobalStorage, Memory, MemoryTransaction,
    ReferenceInterpretation, StorageReference, representation_fault,
};
use crate::machine::{GlobalInitializerTicket, MachineValue};

pub(in crate::machine) enum GlobalInitialValue {
    Pending(GlobalInitializerTicket),
    Initializing,
    Zeroed,
    Value(Representation<ReferenceInterpretation>),
    Retained(MachineValue),
}

pub(in crate::machine) struct GlobalPlacement {
    pub(in crate::machine) image: Arc<dyn crate::machine::ExecutableImage>,
    pub(in crate::machine) ty: TypeId,
    pub(in crate::machine) size: u64,
    pub(in crate::machine) alignment: u64,
    pub(in crate::machine) initial: GlobalInitialValue,
}

impl Memory {
    pub(in crate::machine) fn global_storage(&self, key: GlobalKey) -> Option<GlobalStorage> {
        self.0
            .transact(|transaction| transaction.state.globals.get(&key).cloned())
    }

    /// Give a global key the already-loaded data-image allocation as its storage.
    pub(in crate::machine) fn bind_image_global(
        &self,
        key: GlobalKey,
        prepared: &GlobalPlacement,
        reference: &StorageReference,
    ) -> Result<u64, Fault> {
        self.0.transact(|transaction| {
            transaction.reference_range(reference, prepared.size)?;
            let address = reference.address();
            if !address.is_multiple_of(prepared.alignment.max(1)) {
                return Err(Fault::new("global data-image storage is misaligned"));
            }
            if let Some(existing) = transaction.state.globals.get(&key) {
                if existing.address != address
                    || !existing.allocation.reference.same_allocation(reference)
                    || existing.ty != prepared.ty
                    || existing.size != prepared.size
                {
                    return Err(Fault::new(
                        "global data-image storage conflicts with its existing placement",
                    ));
                }
                return Ok(address);
            }
            let allocation = AllocationValue {
                address,
                reference: reference.clone(),
                pointer: Arc::new(reference.pointer_representation()),
            };
            transaction
                .state
                .globals
                .insert(key.clone(), GlobalStorage {
                    address,
                    key,
                    size: prepared.size,
                    initializer_applied: true,
                    pending_initializer: None,
                    image: Arc::clone(&prepared.image),
                    ty: prepared.ty,
                    allocation,
                });
            Ok(address)
        })
    }

    pub(in crate::machine) fn mark_global_initializer_pending(
        &self,
        key: &GlobalKey,
    ) -> Result<(), Fault> {
        self.0.transact(|transaction| {
            let storage =
                transaction.state.globals.get_mut(key).ok_or_else(|| {
                    Fault::new("global storage disappeared during initialization")
                })?;
            storage.initializer_applied = false;
            Ok(())
        })
    }

    pub(in crate::machine) fn global_storages(&self) -> Vec<(GlobalKey, GlobalStorage)> {
        self.0.transact(|transaction| {
            transaction
                .state
                .globals
                .iter()
                .map(|(key, storage)| (key.clone(), storage.clone()))
                .collect()
        })
    }

    pub(in crate::machine) fn remove_global_roots(&self, roots: &[(GlobalKey, StorageReference)]) {
        self.0.transact(|transaction| {
            for (key, allocation) in roots {
                if transaction
                    .state
                    .globals
                    .get(key)
                    .is_some_and(|storage| storage.allocation.reference.same_allocation(allocation))
                {
                    let storage = transaction
                        .state
                        .globals
                        .remove(key)
                        .expect("validated global");
                    transaction.state.retired.batch().globals.push(storage);
                }
            }
        });
    }

    pub(in crate::machine) fn place_global(
        &self,
        key: GlobalKey,
        prepared: &GlobalPlacement,
    ) -> Result<u64, Fault> {
        self.0.transact(|transaction| {
            if let Some((address, applied, allocation)) =
                transaction.state.globals.get(&key).map(|storage| {
                    (
                        storage.address,
                        storage.initializer_applied,
                        storage.allocation.reference.clone(),
                    )
                })
            {
                if !applied
                    && let Some(value) = match &prepared.initial {
                        GlobalInitialValue::Value(value) => Some(value),
                        GlobalInitialValue::Retained(value) => Some(value.representation()),
                        GlobalInitialValue::Pending(_)
                        | GlobalInitialValue::Initializing
                        | GlobalInitialValue::Zeroed => None,
                    }
                {
                    if prepared.size != 0 {
                        transaction.write_reference(&allocation, value)?;
                    }
                    transaction
                        .state
                        .globals
                        .get_mut(&key)
                        .expect("the transaction owns the global")
                        .initializer_applied = true;
                }
                if !applied && matches!(prepared.initial, GlobalInitialValue::Initializing) {
                    transaction
                        .state
                        .globals
                        .get_mut(&key)
                        .expect("the transaction owns the global")
                        .initializer_applied = true;
                }
                return Ok(address);
            }

            let initial = match prepared.initial {
                GlobalInitialValue::Pending(_) => {
                    Representation::zeroed_uninitialized(prepared.size.max(1) as usize)
                },
                GlobalInitialValue::Initializing
                | GlobalInitialValue::Zeroed
                | GlobalInitialValue::Value(_)
                | GlobalInitialValue::Retained(_) => {
                    Representation::zeroed(prepared.size.max(1) as usize)
                },
            }
            .map_err(representation_fault)?;
            let allocation =
                transaction.intern_representation(&initial, prepared.alignment.max(1))?;
            transaction
                .state
                .allocations
                .get_mut(&allocation.reference.allocation)
                .expect("new global allocation lifetime")
                .attach()
                .global_origin = Some(key.clone());
            match &prepared.initial {
                GlobalInitialValue::Pending(_) => {},
                GlobalInitialValue::Value(value) if prepared.size != 0 => {
                    transaction.write_reference(&allocation.reference, value)?;
                },
                GlobalInitialValue::Retained(value) if prepared.size != 0 => {
                    transaction.write_reference(&allocation.reference, value.representation())?;
                },
                GlobalInitialValue::Zeroed
                | GlobalInitialValue::Value(_)
                | GlobalInitialValue::Retained(_)
                | GlobalInitialValue::Initializing => {},
            }
            let address = allocation.address();
            let pending_initializer = match &prepared.initial {
                GlobalInitialValue::Pending(ticket) => Some(ticket.clone()),
                _ => None,
            };
            transaction
                .state
                .globals
                .insert(key.clone(), GlobalStorage {
                    address,
                    key,
                    size: prepared.size,
                    image: Arc::clone(&prepared.image),
                    ty: prepared.ty,
                    pending_initializer,
                    initializer_applied: matches!(
                        prepared.initial,
                        GlobalInitialValue::Value(_)
                            | GlobalInitialValue::Retained(_)
                            | GlobalInitialValue::Initializing
                    ),
                    allocation,
                });
            Ok(address)
        })
    }

    pub(in crate::machine) fn pending_global_access(
        &self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<Option<(GlobalKey, GlobalInitializerTicket, StorageReference)>, Fault> {
        self.0
            .transact(|transaction| transaction.pending_global_access(reference, size))
    }

    pub(in crate::machine) fn publish_global_initializer(
        &self,
        key: &GlobalKey,
        ticket: &GlobalInitializerTicket,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.0.transact(|transaction| {
            let (allocation, size, pending, already_initialized) = {
                let global = transaction
                    .state
                    .globals
                    .get(key)
                    .ok_or_else(|| Fault::new("pending global storage disappeared"))?;
                (
                    global.allocation.reference.clone(),
                    global.size,
                    global.pending_initializer.as_ref(),
                    global.initializer_applied,
                )
            };
            if !pending.is_some_and(|pending| pending.same_issuer(ticket)) {
                return Err(Fault::new("pending global initializer ticket changed"));
            }
            if already_initialized {
                return Ok(());
            }
            if value.len() as u64 != size {
                return Err(Fault::new(
                    "global initializer has the wrong storage extent",
                ));
            }
            if size != 0 {
                transaction.write_reference(&allocation, value)?;
            }
            let global = transaction
                .state
                .globals
                .get_mut(key)
                .expect("validated pending global");
            global.initializer_applied = true;
            Ok(())
        })
    }

    pub(in crate::machine) fn hosted_argv_address(
        &self,
        arguments: &[Vec<u8>],
    ) -> Result<u64, Fault> {
        self.0.transact(|transaction| {
            if let Some((placed, address)) = &transaction.state.hosted_argv
                && placed == arguments
            {
                return Ok(*address);
            }
            // Each element keeps the interned string it names, so argv words
            // stay compile-time addresses rather than bare numbers.
            let mut pointers =
                Representation::zeroed((arguments.len() + 1) * 8).map_err(representation_fault)?;
            for (index, argument) in arguments.iter().enumerate() {
                let data = transaction.intern_c_string(argument)?;
                // The detached array retires only its own plain bytes.
                drop(
                    pointers
                        .write_reference(
                            index * 8..index * 8 + 8,
                            &data.address.to_le_bytes(),
                            ReferenceInterpretation::Storage(data.reference),
                        )
                        .map_err(|refused| Fault::new(refused.error.to_string()))?,
                );
            }
            let address = transaction.intern_representation(&pointers, 8)?.address;
            transaction.state.hosted_argv = Some((arguments.to_vec(), address));
            Ok(address)
        })
    }
}

impl MemoryTransaction<'_> {
    pub(in crate::machine) fn pending_global_access(
        &mut self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<Option<(GlobalKey, GlobalInitializerTicket, StorageReference)>, Fault> {
        let (allocation, _) = self.checked_region(reference, size as u64)?;
        Ok(self.pending_initializer(allocation, reference))
    }

    /// Only place_global issues pending tickets; a bound data-image alias is
    /// already published and has no independent initializer.
    pub(super) fn pending_initializer(
        &self,
        lifetime: &AllocationLifetime,
        reference: &StorageReference,
    ) -> Option<(GlobalKey, GlobalInitializerTicket, StorageReference)> {
        let global = self.state.globals.get(lifetime.global_origin()?)?;
        if global.initializer_applied || !global.allocation.reference.same_allocation(reference) {
            return None;
        }
        Some((
            global.key.clone(),
            global.pending_initializer.clone()?,
            global.allocation.reference.clone(),
        ))
    }

    /// A native pointer grants byte access even when the VM never loaded its
    /// pointee. Retain the exact global ticket before native visibility changes.
    pub(in crate::machine) fn require_global_publication(
        &mut self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<(), Fault> {
        if let Some((key, ticket, allocation)) = self.pending_global_access(reference, size)? {
            return Err(Fault::global_input_required(
                super::super::GlobalInputWaitDescriptor {
                    key,
                    ticket,
                    allocation,
                    source: None,
                },
            ));
        }
        Ok(())
    }
}
