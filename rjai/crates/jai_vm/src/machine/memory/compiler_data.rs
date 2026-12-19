use std::rc::Rc;

use jai_engine::{
    CompilerDataAuthority, CompilerDataBacking, CompilerDataIdentity, WorkspaceError,
};

use super::*;

#[derive(Debug)]
pub struct CompilerBacking {
    pub(crate) storage: StorageReference,
    memory: MemoryAccess,
    assumed_initialized: bool,
    pub(crate) length: u64,
    pub(crate) source: Option<jai_jir::SourceSpan>,
}

#[derive(Debug)]
struct CompilerBackingProvider(Arc<CompilerBacking>);

#[derive(Clone)]
pub(crate) struct CompilerCaptureRoot {
    pub(super) storage: StorageReference,
    pub(super) memory: MemoryAccess,
}

impl CompilerCaptureRoot {
    pub(crate) fn storage(&self) -> &StorageReference {
        &self.storage
    }
}

#[derive(Clone, Debug)]
pub struct CompilerDataToken {
    storage: StorageReference,
    length: u64,
}

impl CompilerDataToken {
    /// Check the published world, identity and logical backing size before
    /// putting a coordinator reply into guest memory. Numeric handles alone
    /// cannot authorize a different store's backing.
    pub(in crate::machine) fn authenticate(
        &self,
        memory: &MemoryDomain,
        workspace: Option<crate::machine::WorkspaceIdentity>,
        expected: jai_engine::CompilerDataIdentity,
        count: Option<u64>,
    ) -> Result<(), Fault> {
        let authority = self
            .storage
            .compiler_authority(memory)?
            .ok_or_else(|| Fault::new("Compiler data token is not bound"))?;
        let owner = match expected {
            jai_engine::CompilerDataIdentity::Global(h) => h.workspace,
            jai_engine::CompilerDataIdentity::Segment(h) => h.workspace,
        };
        if count.is_some_and(|count| count != self.length)
            || authority.identity() != Some(expected)
            || !workspace.is_some_and(|workspace| {
                workspace.handle == owner && authority.belongs_to_store_identity(workspace.store)
            })
        {
            return Err(Fault::new(
                "Compiler data reply does not match the issued workspace, backing identity or length",
            ));
        }
        Ok(())
    }

    pub(crate) fn storage(&self) -> StorageReference {
        self.storage.clone()
    }
}

impl CompilerDataBacking for CompilerBackingProvider {
    fn byte_count(&self) -> u64 {
        self.0.length
    }

    fn read_bytes(&self) -> Result<Vec<u8>, WorkspaceError> {
        self.0
            .representation()
            .and_then(|value| {
                value
                    .initialized_bytes(0..value.len())
                    .map(<[u8]>::to_vec)
                    .map_err(representation_fault)
            })
            .map_err(|fault| WorkspaceError::DataStorage(fault.into_detail().message))
    }

    fn bind(
        &self,
        authority: &std::sync::Arc<CompilerDataAuthority>,
        contents: jai_engine::CompilerDataContents,
    ) -> Result<(), WorkspaceError> {
        self.0
            .memory
            .with_service_owner(|owner| {
                owner.transact(|transaction| {
                    self.0.storage.allocation_in(transaction)?;
                    // The draft has copied the caller's lanes but no guest can
                    // observe its returned view yet. Bind the reset image under
                    // the very same owner and lifetime as that view.
                    use jai_engine::CompilerDataContents as C;
                    let initial = match contents {
                        C::Token | C::Current => None,
                        C::Initial | C::ZeroFill => {
                            let value = transaction.read_capture_value(&self.0.storage, self.0.length)?;
                            // Validate the supplied view, not the live view at the output cut.
                            if contents == C::ZeroFill && (self.0.assumed_initialized || value.reference_slices().next().is_some() || !value.initialized_bytes(0..value.len()).is_ok_and(|bytes| bytes.iter().all(|&b| b == 0))) {
                                return Err(Fault::compiler_input("Zero-fill Compiler data needs initialized zero bytes without references."));
                            }
                            Some(Arc::new(value))
                        }
                    };
                    let lifetime = transaction
                        .state
                        .allocations
                        .get_mut(&self.0.storage.allocation)
                        .expect("validated compiler allocation");
                    if lifetime.symbolic().is_some() {
                        return Err(Fault::new("Compiler storage is already bound"));
                    }
                    lifetime.attach().symbolic = Some(SymbolicAllocation::Compiler {
                        authority: Arc::downgrade(authority),
                        initial,
                    });
                    if let Some(block) = transaction
                        .state
                        .blocks
                        .get_mut(&self.0.storage.allocation.address)
                        && block.lifetime == self.0.storage.allocation
                    {
                        block.freeable = false;
                        let previous = transaction.state.compiler_blocks.insert(
                            self.0.storage.allocation.address,
                            self.0.storage.allocation,
                        );
                        debug_assert!(previous.is_none());
                    }
                    Ok(())
                })
            })
            .map_err(|fault| if matches!(fault.kind, crate::machine::FaultKind::ProgramBehavior(crate::machine::ProgramBehaviorKind::CompilerInput)) { WorkspaceError::DataPlacement(fault.into_detail().message) } else { WorkspaceError::DataStorage(fault.into_detail().message) })
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl CompilerBacking {
    pub(crate) fn capture_root(&self) -> CompilerCaptureRoot {
        CompilerCaptureRoot {
            storage: self.storage.clone(),
            memory: self.memory.clone(),
        }
    }

    pub(crate) fn compiler_authority(&self) -> Result<Option<Arc<CompilerDataAuthority>>, Fault> {
        self.memory
            .with_service_owner(|owner| self.storage.compiler_authority(owner))
    }

    pub fn from_provider(provider: &Rc<dyn CompilerDataBacking>) -> Result<&Self, Fault> {
        provider
            .as_any()
            .downcast_ref::<CompilerBackingProvider>()
            .map(|provider| provider.0.as_ref())
            .ok_or_else(|| Fault::new("Compiler data has a different execution owner"))
    }

    pub fn provider(backing: &Arc<Self>) -> Rc<dyn CompilerDataBacking> {
        Rc::new(CompilerBackingProvider(Arc::clone(backing)))
    }

    pub fn is_provider(backing: &Arc<Self>, provider: &Rc<dyn CompilerDataBacking>) -> bool {
        provider
            .as_any()
            .downcast_ref::<CompilerBackingProvider>()
            .is_some_and(|existing| Arc::ptr_eq(&existing.0, backing))
    }

    pub fn compiler_data_binding(
        &self,
        symbol: String,
        store_identity: u64,
    ) -> Result<CompilerDataBinding, Fault> {
        let authority = self
            .compiler_authority()?
            .ok_or_else(|| Fault::new("Compiler data has no allocation authority"))?;
        if !authority.belongs_to_store_identity(store_identity) {
            return Err(Fault::new(
                "Compiler data belongs to another workspace store",
            ));
        }
        if authority.identity().is_none() {
            return Err(Fault::new("Compiler data has no allocation authority"));
        }
        Ok(CompilerDataBinding {
            symbol,
            storage: self.storage.clone(),
        })
    }

    pub fn token(&self) -> Result<CompilerDataToken, Fault> {
        self.compiler_authority()?
            .ok_or_else(|| Fault::new("Compiler data has no allocation authority"))?;
        Ok(CompilerDataToken {
            length: self.length,
            storage: self.storage.clone(),
        })
    }

    pub(in crate::machine) fn representation(
        &self,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.memory
            .with_service_owner(|owner| owner.read_reference(&self.storage, self.length))
    }
}

#[must_use = "keep the draft live until its backing has been bound"]
pub(in crate::machine) struct CompilerDataDraft {
    domain: std::sync::Weak<MemoryDomain>,
    allocation: AllocationValue,
    pub(in crate::machine) assumed_initialized: bool,
    length: u64,
    source: Option<jai_jir::SourceSpan>,
}

impl CompilerDataDraft {
    pub(in crate::machine) fn new(
        memory: &Memory,
        value: &Representation<ReferenceInterpretation>,
        source: Option<jai_jir::SourceSpan>,
    ) -> Result<Self, Fault> {
        value
            .initialized_bytes(0..value.len())
            .map_err(representation_fault)?;
        let allocation = memory
            .allocate_with_origin(
                (value.len() as u64).max(1),
                8,
                jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            )
            .map_err(HeapFailure::into_fault)?;
        let draft = Self {
            domain: Arc::downgrade(&memory.0),
            assumed_initialized: false,
            allocation,
            length: value.len() as u64,
            source,
        };
        memory
            .domain()
            .write_reference(&draft.allocation.reference, value)?;
        Ok(draft)
    }

    pub(in crate::machine) fn backing(
        &self,
        machine: &crate::machine::Machine,
    ) -> Arc<CompilerBacking> {
        debug_assert_eq!(self.allocation.reference.domain, machine.memory.0.identity);
        Arc::new(CompilerBacking {
            storage: self.allocation.reference.clone(),
            memory: MemoryAccess::new(machine),
            length: self.length,
            assumed_initialized: self.assumed_initialized,
            source: self.source,
        })
    }
}

// A suspended request can be abandoned between custody and publication. A
// successful bind transfers ownership by marking the allocation non-freeable.
impl Drop for CompilerDataDraft {
    fn drop(&mut self) {
        let Some(domain) = self.domain.upgrade() else {
            return;
        };
        domain.transact(|transaction| {
            let owned = transaction
                .state
                .blocks
                .get(&self.allocation.address())
                .is_some_and(|block| {
                    block.freeable && block.lifetime == self.allocation.reference.allocation
                });
            if owned {
                // The live, freeable block was checked under this same transaction.
                // Its extent is maintained inside the arena by the allocator.
                transaction
                    .free(self.allocation.address())
                    .expect("owned compiler draft has a valid allocation extent");
            }
        });
    }
}

impl MemoryDomain {
    pub(in crate::machine) fn retire_expired_compiler_data(&self) -> Result<(), Fault> {
        self.transact(|transaction| transaction.retire_expired_compiler_data())
    }
}

impl MemoryTransaction<'_> {
    pub(super) fn retire_expired_compiler_data(&mut self) -> Result<(), Fault> {
        let expired = self
            .state
            .compiler_blocks
            .values()
            .copied()
            .filter(|identity| self.state.allocations[identity].native_uses == 0)
            .map(|allocation| StorageReference {
                view_origin: None,
                carrier_log2: 0,
                domain: self.owner.identity,
                allocation,
                offset: 0,
            })
            .filter(|reference| reference.compiler_authority_in(self).is_err())
            .collect::<Vec<_>>();
        for reference in expired {
            self.retire_compiler_data(&reference)?;
        }
        Ok(())
    }
    pub(super) fn retire_compiler_data(
        &mut self,
        reference: &StorageReference,
    ) -> Result<(), Fault> {
        if reference.allocation_in(self)?.native_uses != 0
            || reference.compiler_authority_in(self).is_ok()
        {
            return Ok(());
        }
        let retired = {
            let Some(block) = self.state.blocks.get_mut(&reference.allocation.address) else {
                return Ok(());
            };
            if block.lifetime != reference.allocation {
                return Ok(());
            }
            block.freeable = true;
            self.state.free(reference.allocation.address)?
        };
        self.state.retired.retire_references(retired);
        Ok(())
    }
}

impl StorageReference {
    pub(in crate::machine) fn is_allocation_start(&self) -> bool {
        self.offset == 0
    }

    #[cfg(test)]
    pub(in crate::machine) fn read_value(
        &self,
        owner: &MemoryDomain,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        owner.read_reference(self, size)
    }

    /// Classify an unused address without requiring ordinary storage to
    /// remain live. A positive match still needs workspace and extent checks.
    pub(in crate::machine) fn is_compiler_storage(
        &self,
        owner: &MemoryDomain,
    ) -> Result<bool, Fault> {
        owner.transact(|transaction| {
            if self.domain == transaction.owner.identity && !self.is_live_in(transaction) {
                return Ok(false);
            }
            Ok(self.compiler_authority_in(transaction)?.is_some())
        })
    }

    pub(in crate::machine) fn compiler_authority(
        &self,
        owner: &MemoryDomain,
    ) -> Result<Option<std::sync::Arc<CompilerDataAuthority>>, Fault> {
        owner.transact(|transaction| self.compiler_authority_in(transaction))
    }

    pub(super) fn compiler_authority_in(
        &self,
        transaction: &MemoryTransaction<'_>,
    ) -> Result<Option<Arc<CompilerDataAuthority>>, Fault> {
        self.allocation_in(transaction)?.compiler_authority()
    }
}

/// A compiler segment is usable in the VM but cannot name a native allocation.
pub(super) enum StaticTarget {
    Ordinary,
    Segment,
    Named(String),
}

impl AllocationLifetime {
    fn compiler_binding(
        &self,
    ) -> Result<Option<(Arc<CompilerDataAuthority>, CompilerDataIdentity)>, Fault> {
        let Some(SymbolicAllocation::Compiler { authority, .. }) = self.symbolic() else {
            return Ok(None);
        };
        let expired = || Fault::new("compiler data belongs to an expired workspace");
        let authority = authority.upgrade().ok_or_else(expired)?;
        let identity = authority.identity().ok_or_else(expired)?;
        Ok(Some((authority, identity)))
    }

    pub(super) fn compiler_authority(&self) -> Result<Option<Arc<CompilerDataAuthority>>, Fault> {
        Ok(self.compiler_binding()?.map(|(authority, _)| authority))
    }

    pub(super) fn static_target(&self) -> Result<StaticTarget, Fault> {
        if let Some(SymbolicAllocation::Global(symbol)) = self.symbolic() {
            return Ok(StaticTarget::Named(symbol.clone()));
        }
        Ok(match self.compiler_binding()? {
            Some((_, CompilerDataIdentity::Global(handle))) => {
                StaticTarget::Named(jai_engine::global_data_symbol_name(handle))
            },
            Some((_, CompilerDataIdentity::Segment(_))) => StaticTarget::Segment,
            None => StaticTarget::Ordinary,
        })
    }
}

impl StorageReference {
    pub(in crate::machine) fn static_symbol(
        &self,
        owner: &MemoryDomain,
    ) -> Result<Option<String>, Fault> {
        Ok(
            match owner.transact(|tx| self.allocation_in(tx)?.static_target())? {
                StaticTarget::Named(symbol) => Some(symbol),
                StaticTarget::Ordinary | StaticTarget::Segment => None,
            },
        )
    }

    pub(in crate::machine) fn static_data_target(
        &self,
        owner: &MemoryDomain,
    ) -> Result<Option<(String, i128)>, Fault> {
        Ok(self
            .static_symbol(owner)?
            .map(|symbol| (symbol, self.offset)))
    }

    pub(in crate::machine) fn compiler_pointer_constant(
        &self,
        owner: &MemoryDomain,
    ) -> Result<Option<jai_semantic_model::ConstantValue>, Fault> {
        Ok(self.static_symbol(owner)?.map(|target| {
            jai_semantic_model::ConstantValue::DataPointer {
                target,
                addend: jai_semantic_model::ByteAddend::from_bytes(self.offset.into()),
            }
        }))
    }
}

impl Memory {
    pub(in crate::machine) fn bind_global_symbol(
        &self,
        storage: &StorageReference,
        symbol: &str,
        key: Option<&jai_jir::GlobalKey>,
    ) -> Result<(), Fault> {
        self.0.transact(|transaction| {
            storage.allocation_in(transaction)?;
            let lifetime = transaction
                .state
                .allocations
                .get_mut(&storage.allocation)
                .expect("validated global allocation");
            match lifetime.symbolic() {
                Some(SymbolicAllocation::Global(existing))
                    if existing == symbol && lifetime.global_origin() == key =>
                {
                    Ok(())
                },
                Some(_) => Err(Fault::new(
                    "one allocation has conflicting symbolic identities",
                )),
                None => {
                    if let Some(key) = key {
                        if lifetime.global_origin().is_some_and(|origin| origin != key) {
                            return Err(Fault::new(
                                "one allocation has conflicting source storage identities",
                            ));
                        }
                        lifetime.attach().global_origin = Some(key.clone());
                    }
                    lifetime.attach().symbolic =
                        Some(SymbolicAllocation::Global(symbol.to_owned()));
                    Ok(())
                },
            }
        })
    }
}

/// Immutable binding captured when an executable demand is prepared. The
/// workspace machine, not this binding or stored pointers, retains physical memory.
#[derive(Clone)]
pub struct CompilerDataBinding {
    symbol: String,
    storage: StorageReference,
}

impl CompilerDataBinding {
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    pub(in crate::machine) fn storage(
        &self,
        owner: &MemoryDomain,
    ) -> Result<StorageReference, Fault> {
        self.storage.compiler_authority(owner)?;
        Ok(self.storage.clone())
    }
}
