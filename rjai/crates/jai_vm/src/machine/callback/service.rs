//! Compilation-owned identity and custody for a callback with no native command.

use std::sync::atomic::{AtomicBool, Ordering};

use super::super::native_activation::{EnteredExecution, GuestWaitTicket};
use super::*;

/// The actual callback activation admitted by the compilation's progress router.
///
/// Its source executable is a provider, not the identity of a retired creating
/// job. The original native thread retains execution and floating-point state;
/// the router lends only progress access to the coordinator.
pub struct CompilationServiceActivation {
    owner: crate::ExecutionProgressOwner,
    product: Arc<super::super::ExecutableInputProduct>,
    publisher: crate::CompilerServicePublisher,
    activation: OnceLock<super::super::Activation>,
    _world: Arc<super::super::MachineWorld>,
    thread: std::thread::ThreadId,
    guest: ServiceGuestAccess,
    budget: crate::VmExecutionBudget,
    // Admission belongs to this compilation even when actual native ancestry
    // supplies the inherited scheduling domain.
    clock: Arc<jai_engine::ExecutionCausalClock>,
    domain: Arc<jai_engine::ExecutionCausalDomain>,
    returned: AtomicBool,
}

/// Native-thread entry is independently admitted by the FFI callback route.
/// Reentry instead retains its actual enclosing native access, or its existing
/// inline native invocation when no compiler-scheduled command exists.
#[derive(Clone)]
pub(super) enum ServiceGuestAccess {
    NativeThread,
    InlineNative,
    Entered(EnteredExecution),
}

impl CompilationServiceActivation {
    /// Retain this original observation until the selected guest transition
    /// returns control to the compilation pump.
    pub fn hold_observation(self: &Arc<Self>) -> impl Drop + use<> {
        DeferredCallbackObservation(Arc::clone(self))
    }

    /// Return this same lifecycle observation to its compilation while the
    /// build pump selects the original source coordinator.
    pub fn defer(self: &Arc<Self>) -> Result<(), Fault> {
        self.publisher.requeue_callback_service(self)
    }

    pub(super) fn clock(&self) -> &Arc<jai_engine::ExecutionCausalClock> {
        &self.clock
    }

    pub(crate) fn belongs_to(&self, clock: &Arc<jai_engine::ExecutionCausalClock>) -> bool {
        Arc::ptr_eq(&self.clock, clock)
    }

    pub(crate) fn authenticates_machine(&self, machine: &Machine) -> bool {
        // The activation is resident on the callback's native thread, not in
        // the coordinator's local activation registry. World custody remains
        // valid while it executes and during raw result preparation.
        Arc::ptr_eq(&self._world, &machine.world)
    }

    pub(crate) fn uses_world(&self, world: &Arc<super::super::MachineWorld>) -> bool {
        Arc::ptr_eq(&self._world, world)
    }

    pub(crate) fn source_world(&self) -> &Arc<super::super::MachineWorld> {
        &self._world
    }

    /// Stop only this admitted invocation. Its native stack and bridge still
    /// retire on their original thread; sibling callbacks remain admitted.
    pub fn cancel(&self) {
        self.budget.cancel();
    }

    pub fn effect_domain(&self) -> &Arc<jai_engine::ExecutionCausalDomain> {
        &self.domain
    }

    /// Whether prerequisites borrow a compiler-scheduled ancestor's segment.
    /// Explicit native-thread access is already admitted independently.
    pub fn retains_scheduled_guest_entry(&self) -> bool {
        self.scheduled_guest_segments().is_some()
    }

    fn service_ancestor(&self) -> Option<&Arc<Self>> {
        match &self.guest {
            ServiceGuestAccess::Entered(parent) => parent.service_ancestor(),
            ServiceGuestAccess::NativeThread | ServiceGuestAccess::InlineNative => None,
        }
    }

    /// Actual native-stack ancestry, including a source child which retained
    /// its callback parent's admission. Shared source or domain is not ancestry.
    pub fn is_nested_under(&self, ancestor: &Self) -> bool {
        let mut parent = self.service_ancestor();
        while let Some(entry) = parent {
            if std::ptr::eq(entry.as_ref(), ancestor) {
                return true;
            }
            parent = entry.service_ancestor();
        }
        false
    }

    /// Original callback route owners blocked by this entered native stack.
    /// This includes ancestors retained across intervening source execution.
    pub fn callback_ancestor_owners(
        &self,
    ) -> impl Iterator<Item = crate::ExecutionProgressOwner> + '_ {
        std::iter::successors(self.service_ancestor(), |&entry| entry.service_ancestor())
            .map(|entry| entry.owner())
    }

    /// Native route owners whose stacks cannot advance until this callback
    /// returns. A source callback can sit below a scheduled native command.
    pub(crate) fn suspended_ancestor_owners(
        &self,
    ) -> impl Iterator<Item = crate::ExecutionProgressOwner> + '_ {
        std::iter::once(self.parent_owner()).flatten().chain(
            std::iter::successors(self.service_ancestor(), |&entry| entry.service_ancestor())
                .flat_map(|entry| {
                    [Some(entry.owner()), entry.parent_owner()]
                        .into_iter()
                        .flatten()
                }),
        )
    }

    pub(crate) fn scheduled_guest_segments(
        &self,
    ) -> Option<Arc<super::super::native_activation::GuestSegments>> {
        match &self.guest {
            ServiceGuestAccess::Entered(parent) => parent.scheduled_guest_segments(),
            ServiceGuestAccess::NativeThread | ServiceGuestAccess::InlineNative => None,
        }
    }

    pub(super) fn bind_activation(
        &self,
        machine: &Machine,
        activation: &super::super::Activation,
        product: &Arc<super::super::ExecutableInputProduct>,
    ) -> Result<(), Fault> {
        if !self.authenticates_machine(machine) || !Arc::ptr_eq(product, &self.product) {
            return Err(Fault::new(
                "callback activation has another original world or input",
            ));
        }
        // This transition still runs on the activation's creating thread,
        // before execution removes its Run from the local registry.
        activation.identity(machine).map_err(|cause| {
            Fault::new(format!(
                "callback entry cannot bind its original activation: {cause:?}"
            ))
        })?;
        self.activation
            .set(activation.clone())
            .map_err(|_| Fault::new("callback entry already owns its original activation"))
    }

    /// Actual callback identity and source workspace, distinct from its provider.
    pub fn owner(&self) -> crate::ExecutionProgressOwner {
        self.owner
    }

    /// Executable whose retained source and resources answer service questions.
    pub fn product(&self) -> &Arc<super::super::ExecutableInputProduct> {
        &self.product
    }

    /// The genuine enclosing execution, when this callback entered through one.
    /// This is causal ancestry, not a replacement for this callback's identity.
    pub fn parent_owner(&self) -> Option<crate::ExecutionProgressOwner> {
        match &self.guest {
            ServiceGuestAccess::Entered(parent) => Some(parent.owner()),
            ServiceGuestAccess::NativeThread | ServiceGuestAccess::InlineNative => None,
        }
    }

    /// Guest execution has returned; FFI registration retirement still owns
    /// native bridge quiescence and any remaining native resource custody.
    pub fn guest_returned(&self) -> bool {
        self.returned.load(Ordering::Acquire)
    }

    pub(crate) fn park(&self) -> Result<Option<Arc<GuestWaitTicket>>, Fault> {
        debug_assert_eq!(self.thread, std::thread::current_id());
        match &self.guest {
            ServiceGuestAccess::Entered(parent) => parent.park(),
            // Explicit native execution must not acquire a scheduled-root
            // segment: its native caller may be joining this very thread.
            ServiceGuestAccess::NativeThread | ServiceGuestAccess::InlineNative => Ok(None),
        }
    }
}

struct DeferredCallbackObservation(Arc<CompilationServiceActivation>);

impl Drop for DeferredCallbackObservation {
    fn drop(&mut self) {
        // A closed router already owns terminal receiver drainage.
        drop(self.0.publisher.requeue_callback_service(&self.0));
    }
}

impl std::fmt::Debug for CompilationServiceActivation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CompilationServiceActivation")
            .field("owner", &self.owner)
            .field("parent", &self.parent_owner())
            .field("guest_returned", &self.guest_returned())
            .finish_non_exhaustive()
    }
}

/// Native-stack custody spans callback execution and result preparation.
pub(super) struct ServiceInvocationScope {
    pub(super) entry: Arc<CompilationServiceActivation>,
    route: Option<crate::ExecutionProgressRoute>,
}

impl ServiceInvocationScope {
    pub(super) fn enter(
        world: &Arc<super::super::MachineWorld>,
        product: Arc<super::super::ExecutableInputProduct>,
        publisher: crate::CompilerServicePublisher,
        guest: ServiceGuestAccess,
        budget: crate::VmExecutionBudget,
        clock: &Arc<jai_engine::ExecutionCausalClock>,
    ) -> Result<Self, Fault> {
        // This is the native callback's real admission, before argument
        // preparation can issue queries. Its later VM activation is not its
        // creator's service identity and cannot own this earlier lifetime.
        let identity = super::super::ActivationIdentity::fresh();
        let domain = match &guest {
            ServiceGuestAccess::Entered(parent) => parent.effect_domain(),
            ServiceGuestAccess::NativeThread | ServiceGuestAccess::InlineNative => {
                clock.observe_native_entry().map_err(Fault::new)?
            },
        };
        let workspace = product
            .service_owner()
            .and_then(|owner| owner.workspace_identity());
        let entry = Arc::new(CompilationServiceActivation {
            owner: crate::ExecutionProgressOwner {
                workspace,
                activation: identity,
            },
            product,
            publisher: publisher.clone(),
            activation: OnceLock::new(),
            _world: Arc::clone(world),
            // Native TLS destructors can enter after Rust has destroyed the
            // thread handle. Only the ID survives, including during observation.
            thread: std::thread::current_id(),
            guest,
            budget,
            clock: Arc::clone(clock),
            domain,
            returned: AtomicBool::new(false),
        });
        let route = publisher.register_callback_service(&entry)?;
        Ok(Self { entry, route })
    }
}

impl Drop for ServiceInvocationScope {
    fn drop(&mut self) {
        self.entry.returned.store(true, Ordering::Release);
        if self.route.is_some() {
            self.entry.publisher.retire_callback_service(&self.entry);
        }
    }
}
