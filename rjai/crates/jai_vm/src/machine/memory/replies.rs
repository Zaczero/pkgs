//! The producer workspace owns the original backing of its delivered replies.
//! Never rediscover storage by following mutable guest fields at destruction.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use jai_codetree::CodeRevisionIdentity;

use super::{AllocationIdentity, AllocationValue, Fault, MemoryDomain};
use crate::machine::{Machine, MachineWorld};

/// The session holds one lease per live workspace across subscriptions.
/// Pending replies refer to it weakly; the last release retires published storage.
#[derive(Debug, Default)]
pub struct WorkspaceMessages {
    worlds: Mutex<Vec<MessageStorage>>,
}

#[derive(Debug)]
struct MessageStorage {
    world: Weak<MachineWorld>,
    // Native custody may keep the memory domain alive past its world.
    domain: Weak<MemoryDomain>,
    revisions: Vec<CodeRevisionIdentity>,
    allocations: Vec<AllocationIdentity>,
}

impl WorkspaceMessages {
    pub(in crate::machine) fn retain(
        &self,
        world: &Arc<MachineWorld>,
        allocations: Vec<AllocationIdentity>,
        revisions: impl ExactSizeIterator<Item = CodeRevisionIdentity>,
    ) {
        let mut worlds =
            jai_ffi::lock_preserving_errno(&self.worlds).unwrap_or_else(PoisonError::into_inner);
        let key = Arc::downgrade(world);
        let storage = match worlds.iter().position(|row| row.world.ptr_eq(&key)) {
            Some(index) => &mut worlds[index],
            None => {
                jai_memory::metadata_allocation(worlds.try_reserve(1));
                worlds.push(MessageStorage {
                    world: key,
                    domain: Arc::downgrade(&world.memory.0),
                    revisions: Vec::new(),
                    allocations: Vec::new(),
                });
                worlds.last_mut().expect("inserted delivery world")
            },
        };
        jai_memory::metadata_allocation(storage.revisions.try_reserve(revisions.len()));
        jai_memory::metadata_allocation(storage.allocations.try_reserve(allocations.len()));
        storage.revisions.extend(revisions);
        storage.allocations.extend(allocations);
    }
}

impl AllocationValue {
    pub(in crate::machine) fn reply_identity(&self) -> AllocationIdentity {
        self.reference.allocation
    }
}

impl Machine {
    pub(in crate::machine) fn release_reply_allocations(
        &self,
        allocations: Vec<AllocationIdentity>,
    ) -> Result<(), Fault> {
        self.memory.transact(|transaction| {
            let mut first_error = None;
            for identity in allocations.into_iter().rev() {
                let address = identity.address;
                if transaction
                    .state
                    .blocks
                    .get(&address)
                    .is_none_or(|block| block.lifetime != identity)
                {
                    first_error.get_or_insert_with(|| {
                        Fault::new("unpublished reply is not a live heap allocation")
                    });
                } else if let Err(error) = transaction.free(address) {
                    first_error.get_or_insert(error);
                }
            }
            first_error.map_or(Ok(()), Err)
        })
    }
}

impl Drop for MessageStorage {
    fn drop(&mut self) {
        // Revoke both lookup directions before returning any node storage for
        // reuse. An earlier guest free may already have exposed the same address
        // under a different revision. Never take the memory lock under Code.
        if let Some(world) = self.world.upgrade() {
            let mut values = world.code_values();
            for revision in &self.revisions {
                if let Some(view) = values.views.remove(revision) {
                    for pointer in &view.nodes {
                        let address = pointer.address();
                        if values
                            .node_views
                            .get(&address)
                            .is_some_and(|(key, _)| key == revision)
                        {
                            values.node_views.remove(&address);
                        }
                    }
                }
            }
        }
        let Some(domain) = self.domain.upgrade() else {
            return;
        };
        domain.transact(|transaction| {
            for &identity in self.allocations.iter().rev() {
                let Some(block) = transaction.state.blocks.get_mut(&identity.address) else {
                    continue;
                };
                // A resizable list may already have moved or been freed. Even
                // at the original address its replacement belongs to the guest.
                if block.lifetime != identity {
                    continue;
                }
                // The envelope wasn't guest-freeable. Return the original heap
                // block through normal retirement, including native-use deferral.
                block.freeable = true;
                transaction
                    .free(identity.address)
                    .expect("valid message allocation extent");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::IssuedMessage;
    use crate::machine::memory::NativeVisibilityPreparation;

    #[test]
    fn workspace_retirement_respects_replacement_and_native_custody() {
        let machine = Machine::new().unwrap();
        let memory = &machine.memory;
        let messages = Arc::new(WorkspaceMessages::default());
        let delivery = messages.clone();
        let envelope = memory.allocate(17, 16).unwrap();
        let list = memory.allocate(64, 16).unwrap();
        let other = memory.allocate(7, 16).unwrap();
        let shrink = memory.allocate(111, 16).unwrap();
        memory.publish_message(&envelope.reference, IssuedMessage::Session {
            workspace: 4,
            sequence: 1,
        });
        delivery.retain(
            &machine.world,
            vec![
                envelope.reply_identity(),
                list.reply_identity(),
                shrink.reply_identity(),
            ],
            std::iter::empty(),
        );
        drop(messages);
        assert!(memory.free(envelope.address()).is_err());
        assert!(envelope.reference.is_live(memory.domain()));
        let resized = memory.reallocate(shrink.address(), 11, 16).unwrap();
        assert_eq!(resized.address(), shrink.address());
        memory.free(list.address()).unwrap();
        let replacement = memory.allocate(64, 16).unwrap();
        assert_eq!(list.address(), replacement.address());
        let NativeVisibilityPreparation::Ready(uses) = memory
            .prepare_native_visibility(vec![envelope.reference.clone()])
            .unwrap()
        else {
            panic!("no binder inputs");
        };
        drop(delivery);
        assert!(replacement.reference.is_live(memory.domain()));
        assert!(other.reference.is_live(memory.domain()));
        assert!(!resized.reference.is_live(memory.domain()));
        assert_eq!(
            memory.allocate(128, 16).unwrap().address(),
            shrink.address()
        );
        assert!(!envelope.reference.is_live(memory.domain()));
        let during = memory.allocate(32, 16).unwrap();
        assert_ne!(during.address(), envelope.address());
        drop(uses);
        let after = memory.allocate(32, 16).unwrap();
        assert_eq!(after.address(), envelope.address());
        assert!(!envelope.reference.is_live(memory.domain()));
    }
}
