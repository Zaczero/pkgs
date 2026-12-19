use std::sync::{Arc, Weak};

use super::{MemoryDomain, MemoryIdentity};
use crate::machine::{Fault, Machine};

#[derive(Clone, Debug)]
pub(in crate::machine) struct MemoryAccess {
    pub(super) identity: MemoryIdentity,
    owner: Weak<MemoryDomain>,
}

impl MemoryAccess {
    pub(in crate::machine) fn shares_owner(&self, other: &Self) -> bool {
        self.identity == other.identity && Weak::ptr_eq(&self.owner, &other.owner)
    }

    pub(in crate::machine) fn from_world(world: &Arc<crate::machine::MachineWorld>) -> Self {
        Self {
            identity: world.memory.domain().identity,
            owner: Arc::downgrade(&world.memory.0),
        }
    }

    pub(in crate::machine) fn new(machine: &Machine) -> Self {
        Self::from_world(&machine.world)
    }

    pub(in crate::machine) fn with_owner<T>(
        &self,
        read: impl FnOnce(&MemoryDomain) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let owner = self
            .owner
            .upgrade()
            .ok_or_else(|| Fault::new("retained allocation memory has expired"))?;
        read(&owner)
    }

    pub(in crate::machine) fn with_service_owner<T>(
        &self,
        read: impl FnOnce(&MemoryDomain) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let owner = self
            .owner
            .upgrade()
            .ok_or_else(|| Fault::new("compiler data memory has expired"))?;
        read(&owner)
    }
}

#[cfg(test)]
mod tests {
    use jai_memory::Representation;

    use super::*;

    #[test]
    fn shared_memory_transactions_advance_on_another_pthread_while_execution_is_admitted() {
        let mut machine = Machine::new().unwrap();
        let allocation = machine.memory.allocate(8, 8).unwrap();
        let storage = allocation.reference.clone();
        machine
            .memory
            .write(allocation.address(), &73u64.to_le_bytes())
            .unwrap();
        let memory = machine.memory.clone();
        let before = memory.read_reference(&storage, 8).unwrap();
        let admitted = machine.enter_world();
        let worker_storage = storage.clone();
        let worker_memory = memory.clone();
        std::thread::spawn(move || {
            let value = worker_memory.read_reference(&worker_storage, 8).unwrap();
            assert_eq!(value.initialized_bytes(0..8).unwrap(), &73u64.to_le_bytes());
            worker_memory
                .write_reference(
                    &worker_storage,
                    &Representation::initialized(&83u64.to_le_bytes()).unwrap(),
                )
                .unwrap();
        })
        .join()
        .unwrap();
        assert_eq!(
            before.initialized_bytes(0..8).unwrap(),
            &73u64.to_le_bytes()
        );
        assert_eq!(
            memory
                .read_reference(&storage, 8)
                .unwrap()
                .initialized_bytes(0..8)
                .unwrap(),
            &83u64.to_le_bytes()
        );
        drop(admitted);
    }

    #[test]
    fn observation_succeeds_while_execution_is_admitted_and_preserves_unwind_and_expiry() {
        let mut machine = Machine::new().unwrap();
        let allocation = machine.memory.allocate(8, 8).unwrap();
        let storage = allocation.reference.clone();
        machine
            .memory
            .write(allocation.address(), &73u64.to_le_bytes())
            .unwrap();
        let access = MemoryAccess::new(&machine);
        let world = Arc::downgrade(&machine.world);
        let read = |owner: &MemoryDomain| owner.read_reference(&storage, 8);
        let admitted = machine.enter_world();
        assert_eq!(
            read(admitted.memory.domain())
                .unwrap()
                .initialized_bytes(0..8)
                .unwrap(),
            &73u64.to_le_bytes()
        );
        assert_eq!(
            access
                .with_owner(read)
                .unwrap()
                .initialized_bytes(0..8)
                .unwrap(),
            &73u64.to_le_bytes()
        );
        drop(admitted);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            access.with_owner(|owner| -> Result<(), Fault> {
                owner.transact(|transaction| {
                    transaction.write_reference(
                        &storage,
                        &Representation::initialized(&83u64.to_le_bytes()).unwrap(),
                    )?;
                    panic!("memory access interrupted");
                })
            })
        }))
        .expect_err("the original panic propagates after releasing the memory transaction");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"memory access interrupted")
        );
        assert_eq!(
            access
                .with_owner(read)
                .unwrap()
                .initialized_bytes(0..8)
                .unwrap(),
            &83u64.to_le_bytes()
        );
        {
            let owner = machine.enter_world();
            assert_eq!(
                read(owner.memory.domain())
                    .unwrap()
                    .initialized_bytes(0..8)
                    .unwrap(),
                &83u64.to_le_bytes()
            );
        }
        drop(machine);
        assert!(world.upgrade().is_none());
        assert_eq!(
            access.with_owner(read).unwrap_err().message,
            "retained allocation memory has expired"
        );
    }
}
