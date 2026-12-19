//! Execution-owned native resources and the host shared-memory channel.

#[cfg(test)]
use std::num::NonZeroUsize;
use std::ptr::NonNull;
use std::sync::{Arc, Mutex, OnceLock};

use super::ActivationIdentity;

/// A resource owned by one compile-time execution.
///
/// Channels own all transport handles and mapped views. Terminal cleanup
/// releases resources in reverse registration order.
#[derive(Debug)]
pub(super) enum NativeResource {
    #[cfg(test)]
    Mapping(
        #[expect(dead_code, reason = "the test observes unmapping at retirement")] SharedMapping,
    ),
    Channel(OwnedChannel),
    #[cfg(test)]
    Probe(#[expect(dead_code, reason = "the test observes the order of destruction")] DropProbe),
}

#[derive(Debug)]
struct PublisherGateLease {
    owner: ActivationIdentity,
}

fn publisher_gate() -> &'static Mutex<Option<ActivationIdentity>> {
    static GATE: OnceLock<Mutex<Option<ActivationIdentity>>> = OnceLock::new();
    GATE.get_or_init(|| Mutex::new(None))
}

fn reserve_publisher_gate(owner: ActivationIdentity) -> Option<PublisherGateLease> {
    let mut state = publisher_gate()
        .lock()
        .expect("visualization publisher gate is not poisoned");
    if state.is_some() {
        return None;
    }
    *state = Some(owner);
    Some(PublisherGateLease { owner })
}

impl Drop for PublisherGateLease {
    fn drop(&mut self) {
        let mut state = publisher_gate()
            .lock()
            .expect("visualization publisher gate is not poisoned");
        debug_assert_eq!(*state, Some(self.owner));
        if *state == Some(self.owner) {
            *state = None;
        }
    }
}

/// One invocation of guest code, never a property of the registered
/// callback. Between pumps an attached writer reserves the single viewer
/// slot; no other update can forget or close a suspended run's live writer.
/// Field order closes the writer before releasing its reservation on drop.
pub(super) struct Publisher {
    token: ActivationIdentity,
    writer: Option<(ActivationIdentity, OwnedChannel)>,
    update: Option<ActivationIdentity>,
    reservation: Option<PublisherGateLease>,
}

impl Publisher {
    fn new() -> Box<Self> {
        Box::new(Self {
            token: ActivationIdentity::fresh(),
            writer: None,
            update: None,
            reservation: None,
        })
    }

    fn acquire(&mut self, owner: ActivationIdentity) -> Option<ActivationIdentity> {
        if self.update.is_some() {
            return None;
        }
        if let Some(reservation) = &self.reservation {
            if reservation.owner != owner {
                return None;
            }
        } else {
            self.reservation = Some(reserve_publisher_gate(owner)?);
        }
        let update = ActivationIdentity::fresh();
        self.update = Some(update);
        Some(update)
    }

    fn release(&mut self, owner: ActivationIdentity, update: ActivationIdentity) {
        if self.update == Some(update)
            && self.reservation.as_ref().is_some_and(|r| r.owner == owner)
        {
            self.update = None;
            if self.writer.is_none() {
                self.reservation = None;
            }
        }
    }

    fn in_update(&self) -> bool {
        self.update.is_some()
            && self
                .reservation
                .as_ref()
                .is_some_and(|r| r.owner == self.token)
    }

    fn connect(&mut self, name: &[u8]) -> Option<ActivationIdentity> {
        if !self.in_update() || self.writer.is_some() {
            return None;
        }
        let channel = OwnedChannel::open(name, 0)?;
        let resource = ActivationIdentity::fresh();
        self.writer = Some((resource, channel));
        Some(resource)
    }
}

#[cfg(test)]
/// A shared mapping admitted to the execution owner.
#[derive(Debug)]
pub struct SharedMapping {
    pointer: NonNull<u8>,
    #[cfg(unix)]
    length: NonZeroUsize,
}

#[cfg(test)]
// SAFETY: the mapping is only stored and unmapped by this owner. Access to its
// guest pointer is protected by NativeResourceLease, and no Rust reference to
// the mapped bytes is created or transferred between threads.
unsafe impl Send for SharedMapping {}

#[cfg(test)]
impl SharedMapping {
    /// Take ownership of an existing shared mapping.
    ///
    /// # Safety
    ///
    /// `pointer` must be the base of one live, exclusively owned OS mapping of
    /// the specified byte length, obtained from `mmap` on Unix or `MapViewOfFile`
    /// on Windows. The caller transfers ownership and must stop accessing the
    /// mapping independently; access while registered requires a lease from the
    /// same execution owner.
    pub unsafe fn from_raw_parts(pointer: NonNull<u8>, length: NonZeroUsize) -> Self {
        #[cfg(windows)]
        let _ = length; // Windows unmaps a complete view by base address alone.
        Self {
            pointer,
            #[cfg(unix)]
            length,
        }
    }

    pub(super) fn base_address(&self) -> NonNull<u8> {
        self.pointer
    }
}

#[cfg(test)]
impl Drop for SharedMapping {
    fn drop(&mut self) {
        #[cfg(unix)]
        // SAFETY: construction transfers one live mapping and this owner
        // unmaps it exactly once.
        let unmapped =
            unsafe { libc::munmap(self.pointer.as_ptr().cast(), self.length.get()) } == 0;
        #[cfg(windows)]
        // SAFETY: this owns the live base address returned by the Win32 mapping API.
        let unmapped = unsafe {
            use windows_sys::Win32::System::Memory::{MEMORY_MAPPED_VIEW_ADDRESS, UnmapViewOfFile};
            UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                Value: self.pointer.as_ptr().cast(),
            })
        } != 0;
        debug_assert!(
            unmapped,
            "cannot unmap owned visualization mapping: {}",
            std::io::Error::last_os_error()
        );
    }
}

#[cfg(test)]
#[derive(Debug)]
pub struct DropProbe {
    pub id: u8,
    pub dropped: Arc<Mutex<Vec<u8>>>,
}

#[cfg(test)]
impl Drop for DropProbe {
    fn drop(&mut self) {
        self.dropped
            .lock()
            .expect("test drop-order recorder is not poisoned")
            .push(self.id);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct NativeResourceId(u64);

impl NativeResourceId {
    pub fn get(self) -> u64 {
        self.0
    }
}

#[derive(Default)]
struct ResourceState {
    retired: bool,
    retirement_requested: bool,
    ordinary_runs: usize,
    callback_custodians: usize,
    next_id: u64,
    resources: Vec<(NativeResourceId, NativeResource)>,
}

#[derive(PartialEq, Eq)]
struct NativeResourceScopeIdentity(ActivationIdentity);

pub(super) struct NativeResourceScope {
    // Unlike a producer identity, this is minted for this exact resource scope.
    identity: NativeResourceScopeIdentity,
    state: Mutex<ResourceState>,
}

impl Default for NativeResourceScope {
    fn default() -> Self {
        Self {
            identity: NativeResourceScopeIdentity(ActivationIdentity::fresh()),
            state: Mutex::new(ResourceState::default()),
        }
    }
}

/// All direct channels must survive callback custody: native arguments can
/// expose views without a statically enumerable dependency. Basic's private
/// writer is not part of this store. Explicit services can admit multiple
/// ordinary runs and close admission separately from callback quiescence.
pub(super) struct NativeResourceLease(Lease);

enum Lease {
    Private {
        world: u64,
        scope: OnceLock<Arc<NativeResourceScope>>,
    },
    Admitted {
        scope: Arc<NativeResourceScope>,
        kind: NativeResourceLeaseKind,
    },
}

#[derive(Clone, Copy)]
enum NativeResourceLeaseKind {
    OrdinaryRun,
    CallbackCustody,
}

/// One invocation, including native callbacks materialized by global
/// initializers before its first instruction. Never clone this into code,
/// callable projections, the service registry or the descriptor cache.
pub struct CompileTimeEntry {
    pub(super) inputs: super::ExecutableInputProduct,
    pub(super) resources: Option<PublicationResources>,
}

impl From<super::ExecutableInputProduct> for CompileTimeEntry {
    fn from(inputs: super::ExecutableInputProduct) -> Self {
        Self {
            inputs,
            resources: None,
        }
    }
}

impl CompileTimeEntry {
    pub(super) fn check_machine(&self, machine: &super::Machine) -> Result<(), super::Fault> {
        if let Some(lease) = self.resources.as_ref().and_then(PublicationResources::get)
            && !lease.is_private_to(machine)
        {
            return Err(super::Fault::new(
                "compile-time resources belong to another execution world",
            ));
        }
        Ok(())
    }

    /// A descriptor query has no guest execution or native admission.
    pub fn into_inputs(self) -> super::ExecutableInputProduct {
        self.inputs
    }
}

pub(super) type PublicationResources = std::cell::OnceCell<Arc<NativeResourceLease>>;

// Machine is borrowed exclusively while an entry or a resume runs. Expose
// the producer to every callback preparation path (including relocation),
// and restore on errors and unwind. Reentry constructs a separate Machine.
pub(super) struct Publication<'a> {
    pub(super) machine: &'a mut super::Machine,
    previous: Option<PublicationResources>,
}

impl Drop for Publication<'_> {
    fn drop(&mut self) {
        self.machine.publication = self.previous.take();
    }
}

impl super::Machine {
    pub(super) fn publish_resources(
        &mut self,
        resources: Option<PublicationResources>,
    ) -> Publication<'_> {
        let previous = std::mem::replace(&mut self.publication, resources);
        Publication {
            machine: self,
            previous,
        }
    }

    pub(super) fn publication_lease(&self) -> Option<&Arc<NativeResourceLease>> {
        self.publication.as_ref().map(|slot| {
            slot.get_or_init(|| {
                Arc::new(NativeResourceLease(Lease::Private {
                    world: self.identity,
                    scope: OnceLock::new(),
                }))
            })
        })
    }
}

impl NativeResourceLease {
    fn scope(&self) -> &Arc<NativeResourceScope> {
        match &self.0 {
            Lease::Private { scope, .. } => scope.get_or_init(Arc::default),
            Lease::Admitted { scope, .. } => scope,
        }
    }

    #[cfg(test)]
    pub(super) fn sole_direct_channel(&self) -> (u64, u64) {
        let scope = self.scope();
        let state = scope.state.lock().unwrap();
        let [(id, NativeResource::Channel(_))] = state.resources.as_slice() else {
            panic!("the retained scope should contain only the direct listener")
        };
        (scope.identity.0.get(), id.get())
    }

    pub(super) fn is_private_to(&self, machine: &super::Machine) -> bool {
        matches!(&self.0, Lease::Private { world, .. } if *world == machine.identity)
    }

    fn is_callback_custody(&self) -> bool {
        matches!(&self.0, Lease::Admitted {
            kind: NativeResourceLeaseKind::CallbackCustody,
            ..
        })
    }

    pub(super) fn request_retirement(&self) {
        let Lease::Admitted {
            scope,
            kind: NativeResourceLeaseKind::OrdinaryRun,
        } = &self.0
        else {
            unreachable!("only a primary service run requests retirement");
        };
        // Other ordinary runs, including suspended runs, keep admission open.
        // Callback custody protects resources but cannot prolong admission.
        scope
            .state
            .lock()
            .expect("native resource scope is not poisoned")
            .retirement_requested = true;
    }
}

impl NativeResourceScope {
    pub(super) fn owns(&self, lease: &NativeResourceLease) -> bool {
        matches!(&lease.0, Lease::Admitted { scope, .. } if self.identity == scope.identity)
    }

    #[cfg(test)]
    pub(super) fn lock_for_test(&self) -> impl Drop + '_ {
        self.state
            .lock()
            .expect("native resource scope is not poisoned")
    }

    pub(super) fn is_retired(&self) -> bool {
        self.state
            .lock()
            .expect("native resource scope is not poisoned")
            .retired
    }

    pub(super) fn lease(self: &Arc<Self>) -> Option<NativeResourceLease> {
        self.acquire(NativeResourceLeaseKind::OrdinaryRun)
    }

    pub(super) fn callback_custody(self: &Arc<Self>) -> Option<NativeResourceLease> {
        self.acquire(NativeResourceLeaseKind::CallbackCustody)
    }

    fn acquire(self: &Arc<Self>, kind: NativeResourceLeaseKind) -> Option<NativeResourceLease> {
        let mut state = self
            .state
            .lock()
            .expect("native resource scope is not poisoned");
        if state.retired {
            return None;
        }
        let claims = match kind {
            NativeResourceLeaseKind::OrdinaryRun => &mut state.ordinary_runs,
            NativeResourceLeaseKind::CallbackCustody => &mut state.callback_custodians,
        };
        *claims = claims.checked_add(1).expect("lease count overflow");
        Some(NativeResourceLease(Lease::Admitted {
            scope: Arc::clone(self),
            kind,
        }))
    }

    #[cfg(test)]
    pub(super) fn register(
        &self,
        resource: NativeResource,
    ) -> Result<NativeResourceId, NativeResource> {
        self.register_with_custody(resource, None)
    }

    pub(super) fn register_with_custody(
        &self,
        resource: NativeResource,
        custody: Option<&NativeResourceLease>,
    ) -> Result<NativeResourceId, NativeResource> {
        let mut state = self
            .state
            .lock()
            .expect("native resource scope is not poisoned");
        if state.retired
            && !custody.is_some_and(|lease| lease.is_callback_custody() && self.owns(lease))
        {
            return Err(resource);
        }
        let Some(next_id) = state.next_id.checked_add(1) else {
            return Err(resource);
        };
        let id = NativeResourceId(next_id);
        state.next_id = next_id;
        state.resources.push((id, resource));
        Ok(id)
    }

    #[cfg(test)]
    pub(super) fn release(&self, id: NativeResourceId) -> bool {
        let resource = {
            let mut state = self
                .state
                .lock()
                .expect("native resource scope is not poisoned");
            let Some(index) = state
                .resources
                .iter()
                .position(|(registered, _)| *registered == id)
            else {
                return false;
            };
            state.resources.remove(index).1
        };
        drop(resource);
        true
    }

    /// Close admission and release resources after existing users finish.
    pub(super) fn retire(&self) {
        let resources = {
            let mut state = self
                .state
                .lock()
                .expect("native resource scope is not poisoned");
            state.retired = true;
            if state.ordinary_runs == 0 && state.callback_custodians == 0 {
                Some(std::mem::take(&mut state.resources))
            } else {
                None
            }
        };
        if let Some(resources) = resources {
            drop_resources_reverse(resources);
        }
    }

    #[cfg(test)]
    pub(super) fn resource_count(&self) -> usize {
        self.state
            .lock()
            .expect("native resource scope is not poisoned")
            .resources
            .len()
    }
}

impl Drop for NativeResourceLease {
    fn drop(&mut self) {
        let (scope, kind) = match &self.0 {
            Lease::Private { scope, .. } => {
                if let Some(scope) = scope.get() {
                    scope.retire();
                }
                return;
            },
            Lease::Admitted { scope, kind } => (scope, *kind),
        };
        let resources = {
            let mut state = scope
                .state
                .lock()
                .expect("native resource scope is not poisoned");
            let claims = match kind {
                NativeResourceLeaseKind::OrdinaryRun => &mut state.ordinary_runs,
                NativeResourceLeaseKind::CallbackCustody => &mut state.callback_custodians,
            };
            *claims = claims.checked_sub(1).expect("lease count is balanced");
            // Closing admission and relinquishing the last ordinary run are one
            // mutex transition. Retained callback clones still protect mappings.
            if state.ordinary_runs == 0 && state.retirement_requested {
                state.retired = true;
            }
            if state.retired && state.ordinary_runs == 0 && state.callback_custodians == 0 {
                Some(std::mem::take(&mut state.resources))
            } else {
                None
            }
        };
        if let Some(resources) = resources {
            drop_resources_reverse(resources);
        }
    }
}

fn drop_resources_reverse(resources: Vec<(NativeResourceId, NativeResource)>) {
    for (_, resource) in resources.into_iter().rev() {
        drop(resource);
    }
}

// The same transport is an independent member of the native target archive.
// This copy follows the compiler's ABI; no target descriptor escapes into Jai.
unsafe extern "C" {
    fn jai_channel_listen(name: *const u8, count: i64, extent: i64) -> *mut std::ffi::c_void;
    fn jai_channel_connect(name: *const u8, count: i64) -> *mut std::ffi::c_void;
    fn jai_channel_step(
        channel: *mut std::ffi::c_void,
        address: *mut *mut u8,
        extent: *mut i64,
    ) -> i32;
    fn jai_channel_alive(channel: *mut std::ffi::c_void) -> i32;
    fn jai_channel_reset(channel: *mut std::ffi::c_void);
    fn jai_channel_close(channel: *mut std::ffi::c_void);
}

/// One control connection or listener, including pending rights and the view.
#[derive(Debug)]
pub struct OwnedChannel {
    handle: NonNull<std::ffi::c_void>,
    listener: bool,
    view: Option<super::memory::ChannelRegistration>,
}

// SAFETY: all supported platform handles may change threads. Operations are
// serialized by exclusive ownership or the lease's resource scope mutex.
unsafe impl Send for OwnedChannel {}

impl OwnedChannel {
    fn open(name: &[u8], extent: i64) -> Option<Self> {
        let count = i64::try_from(name.len()).ok()?;
        let listener = extent != 0;
        // SAFETY: the name remains readable for the call. A non-null result
        // transfers one fresh handle, including all cleanup responsibilities.
        let handle = unsafe {
            if listener {
                jai_channel_listen(name.as_ptr(), count, extent)
            } else {
                jai_channel_connect(name.as_ptr(), count)
            }
        };
        Some(Self {
            handle: NonNull::new(handle)?,
            listener,
            view: None,
        })
    }

    fn step(&mut self) -> (i32, *mut u8, i64) {
        let mut address = std::ptr::null_mut();
        let mut extent = 0;
        // SAFETY: exclusive live handle and writable out parameters. The
        // mapping stays owned by the handle, even on an interrupted return.
        let status =
            unsafe { jai_channel_step(self.handle.as_ptr(), &raw mut address, &raw mut extent) };
        (status, address, extent)
    }

    fn step_guest(
        &mut self,
        memory: &super::memory::Memory,
        owner: ActivationIdentity,
    ) -> Result<Vec<u64>, super::Fault> {
        let (status, pointer, extent) = self.step();
        let address = if matches!(status, 1 | 2) {
            // READY or INIT
            if pointer.is_null() || extent <= 0 {
                return Err(super::Fault::new("channel returned an invalid mapped view"));
            }
            if self.view.is_none() {
                // SAFETY: the transport keeps this view stable through re-polls
                // and EOF. Reset and Drop revoke it before the native unmap.
                self.view =
                    Some(unsafe { memory.register_channel(owner, pointer, extent as usize) }?);
            }
            self.view
                .as_ref()
                .expect("registered channel view")
                .address(memory)?
        } else {
            0
        };
        Ok(vec![status as u32 as u64, address, extent as u64])
    }

    fn alive(&mut self) -> i32 {
        // SAFETY: the handle is live and exclusively borrowed.
        unsafe { jai_channel_alive(self.handle.as_ptr()) }
    }

    fn reset(&mut self) {
        self.view = None;
        // SAFETY: the exclusive listener keeps its rendezvous, not its peer.
        unsafe { jai_channel_reset(self.handle.as_ptr()) }
    }
}

impl Drop for OwnedChannel {
    fn drop(&mut self) {
        self.view = None;
        // SAFETY: this is the sole owner, called once after the last borrow.
        unsafe { jai_channel_close(self.handle.as_ptr()) }
    }
}

/// Authority for one instruction, not a lease or an address grant. A reader
/// must still validate the live view and range under the memory lock.
#[derive(Clone, Copy, Default)]
pub(super) struct ChannelAccess {
    direct: Option<ActivationIdentity>,
    publisher: Option<ActivationIdentity>,
}

impl ChannelAccess {
    pub(super) fn owns(self, owner: ActivationIdentity) -> bool {
        self.direct == Some(owner) || self.publisher == Some(owner)
    }

    #[cfg(test)]
    pub(super) fn direct(owner: ActivationIdentity) -> Self {
        Self {
            direct: Some(owner),
            publisher: None,
        }
    }
}

/// Recursive descriptor readers (including serde visitors) share this
/// instruction's access only while constructing owned host inputs. Never
/// attach it to the shared world, suspended operation, or native arguments.
pub(super) struct DescriptorInputs<'a> {
    pub(super) machine: &'a mut super::Machine,
    previous: ChannelAccess,
}

impl Drop for DescriptorInputs<'_> {
    fn drop(&mut self) {
        self.machine.descriptor_channels = self.previous;
    }
}

impl super::Machine {
    pub(super) fn descriptor_inputs(&mut self, access: ChannelAccess) -> DescriptorInputs<'_> {
        let previous = std::mem::replace(&mut self.descriptor_channels, access);
        DescriptorInputs {
            machine: self,
            previous,
        }
    }

    /// Use the current frame and callback or publication custody. Merely
    /// reading a descriptor cannot create a new publication or scope.
    pub(super) fn channel_access(
        &self,
        product: &super::ExecutableInputProduct,
        custody: Option<&NativeResourceLease>,
        publisher: Option<&Publisher>,
    ) -> ChannelAccess {
        let lease = match product.service_owner() {
            Some(provider) => {
                let Some(lease) = custody.filter(|l| provider.owns_native_resource_lease(l)) else {
                    return ChannelAccess::default();
                };
                Some(lease)
            },
            None => {
                let Some(slot) = &self.publication else {
                    return ChannelAccess::default();
                };
                slot.get().map(Arc::as_ref)
            },
        };
        let direct = lease.and_then(|lease| match &lease.0 {
            Lease::Private { scope, .. } => scope.get().map(|s| s.identity.0),
            Lease::Admitted { scope, .. } => Some(scope.identity.0),
        });
        ChannelAccess {
            direct,
            publisher: publisher.filter(|p| p.in_update()).map(|p| p.token),
        }
    }

    pub(super) fn execute_native_resource_op(
        &mut self,
        budget: Option<&crate::VmExecutionBudget>,
        observations: &mut super::memory::ObservationSegment,
        allocations: &[super::memory::StorageReference],
        image: &super::Image<'_>,
        publisher: &mut Option<Box<Publisher>>,
        product: &super::ExecutableInputProduct,
        custody: Option<&NativeResourceLease>,
        operation: &jai_jir::ExecutionResourceOp,
        frames: &[super::exec::Frame],
        slots: &mut super::exec::SlotWindow<'_>,
        operands: &[(super::decode::Slot, jai_semantic_model::TypeId, u32)],
        results: &[(super::decode::Slot, jai_semantic_model::TypeId, u32)],
        source: Option<jai_jir::SourceSpan>,
    ) -> Result<(), super::Fault> {
        let fault = |message: &str| super::Fault::new(message).at_source(source);
        use jai_jir::ExecutionResourceOp as Op;
        let provider = product.service_owner();
        let authorized = match provider {
            Some(owner) => custody.is_some_and(|lease| owner.owns_native_resource_lease(lease)),
            None => self.publication.is_some(),
        };
        // An explicitly owned nested product may use its own ordinary gate,
        // never the caller's writer, direct channels or retained admission.
        let gate_owner = |publisher: &Publisher| {
            if authorized {
                Some(publisher.token)
            } else {
                provider.map(|p| p.nested_gate_owner())
            }
        };
        let direct = |machine: &Self| -> Result<Arc<NativeResourceScope>, super::Fault> {
            if !authorized {
                return Err(fault("a channel needs its execution owner's active lease"));
            }
            let lease = match provider {
                Some(_) => custody.expect("authenticated service lease"),
                None => machine
                    .publication_lease()
                    .expect("active publication")
                    .as_ref(),
            };
            Ok(Arc::clone(lease.scope()))
        };
        if results.len() != operation.result_count() {
            return Err(fault(
                "an execution-resource operation returned the wrong result count",
            ));
        }
        if results.iter().any(|(_, _, size)| *size == 0 || *size > 8) {
            return Err(fault("an execution-resource result has an invalid width"));
        }
        let word = |index: usize| -> Result<u64, super::Fault> {
            let (slot, _, size) = operands
                .get(index)
                .copied()
                .ok_or_else(|| fault("an execution-resource operation is missing an operand"))?;
            if size != 8 {
                return Err(fault("an execution-resource operand must be 64 bits"));
            }
            Ok(u64::from_le_bytes(
                slots
                    .bytes(slot, 8)?
                    .try_into()
                    .expect("8-byte resource operand"),
            ))
        };
        // Synchronization needs no OS resource or worker lifecycle authority.
        // The world authenticates each reference again in the transaction.
        let thread_storage = |index: usize| {
            let (slot, ty, _) = operands[index];
            let Some(super::ReferenceInterpretation::Storage(storage)) =
                slots.interpretation(slot)?
            else {
                return Err(fault("Thread synchronization needs VM storage"));
            };
            if !matches!(
                image.types.get(ty),
                Some(jai_semantic_model::Type::Pointer { .. })
            ) || storage.address() != word(index)?
            {
                return Err(fault("invalid Thread synchronization pointer"));
            }
            Ok(storage)
        };
        let thread_permit = || -> Result<_, super::Fault> {
            let location = thread_storage(0)?;
            let (result, _, 1) = results[0] else {
                return Err(fault("invalid Thread permit result"));
            };
            Ok((location, result, word(1)? as i64))
        };
        let result = match operation {
            Op::ThreadAcquire { .. } => {
                let (location, result, argument) = thread_permit()?;
                let success = self
                    .memory
                    .domain()
                    .acquire_permit(location, argument, budget)?;
                slots.fill_initialized(result, 1, u8::from(success))?;
                None
            },
            Op::ThreadRelease { .. } => {
                let (location, result, argument) = thread_permit()?;
                let limit =
                    i32::try_from(argument).map_err(|_| fault("invalid Thread permit limit"))?;
                let success = self.memory.domain().release_permit(location, limit)?;
                slots.fill_initialized(result, 1, u8::from(success))?;
                None
            },
            Op::ThreadWake { .. } => {
                let location = thread_storage(0)?;
                let (flag, _, 1) = operands[1] else {
                    return Err(fault("invalid Thread wake flag"));
                };
                self.memory
                    .domain()
                    .notify(location, slots.bytes(flag, 1)?[0] != 0)?;
                None
            },
            Op::ThreadConditionWait { .. } => {
                let location = thread_storage(0)?;
                self.memory
                    .domain()
                    .wait_condition(location, thread_storage(1)?, budget)?;
                None
            },
            Op::ThreadCaller | Op::ThreadStart { .. } | Op::ThreadJoin { .. } => {
                if !authorized || provider.is_some() {
                    return Err(fault("Thread needs a private compile-time execution"));
                }
                let allowed = self.loader_admission.allows_worker_lifecycle();
                if matches!(operation, Op::ThreadCaller) {
                    // This must identify the caller even across nested callbacks,
                    // a replaced Context, or guest return followed by TLS cleanup.
                    let caller = if allowed {
                        std::thread::current_id().as_u64().get()
                    } else {
                        0
                    };
                    return put_resource_results(self, image, slots, results, &[caller], source);
                }
                let Some(super::ReferenceInterpretation::Storage(storage)) =
                    slots.interpretation(operands[0].0)?
                else {
                    return Err(fault("Thread needs its original VM storage"));
                };
                let Some(jai_semantic_model::Type::Pointer { pointee, .. }) =
                    image.types.get(operands[0].1)
                else {
                    return Err(fault("Thread needs a pointer operand"));
                };
                let (size, alignment) = self.layout_extent(image, *pointee)?;
                storage.validate_view_extent(self.memory.domain(), size, alignment)?;
                if storage.foreign_writable(self.memory.domain()) {
                    return Err(fault("Thread storage is exposed to native writes"));
                }
                // Even a zero-time join poll can launch an OS observer.
                // Reject before changing custody or letting a child run.
                let value = if !allowed {
                    0
                } else if matches!(operation, Op::ThreadStart { .. }) {
                    let Some(super::ReferenceInterpretation::Procedure(entry)) =
                        slots.interpretation(operands[1].0)?
                    else {
                        return Err(fault("Thread needs its original entry procedure"));
                    };
                    // The stock thread_start wrapper is the top frame. Keep its
                    // caller's source even if the workspace closes before join.
                    let registration = frames.iter().rev().nth(1).map(super::exec::trace_site);
                    self.start_worker(product, entry, storage, operands[0].1, registration)?
                } else {
                    u64::from(self.execution_policy.join_worker(
                        &self.world,
                        storage,
                        word(1)?,
                        word(2)? as i64,
                        budget,
                    )?)
                };
                Some(vec![value])
            },
            Op::BeginObservation => {
                let scope = observations.begin(&self.memory);
                return put_resource_results(self, image, slots, results, &[scope], source);
            },
            Op::BeginPriorWriteObservation => {
                let scope = observations.begin_prior_writes(&self.memory);
                return put_resource_results(self, image, slots, results, &[scope], source);
            },
            Op::ObserveRange { .. } => {
                let address = word(1)?;
                let reference = match slots.interpretation(operands[1].0).ok().flatten() {
                    Some(super::ReferenceInterpretation::Storage(r)) => Some(r.clone()),
                    Some(super::ReferenceInterpretation::NativePointer) => {
                        self.memory.native_pointer_reference(address, allocations)
                    },
                    _ => None,
                };
                let seen = observations.register(
                    word(0)?,
                    reference.as_ref(),
                    address,
                    word(2)?,
                    word(3)?,
                );
                return put_resource_results(
                    self,
                    image,
                    slots,
                    results,
                    &[u64::from(seen)],
                    source,
                );
            },
            Op::PollObservation { .. } => {
                let change = observations.poll(word(0)?);
                return put_resource_results(
                    self,
                    image,
                    slots,
                    results,
                    &[change.unwrap_or_default(), u64::from(change.is_some())],
                    source,
                );
            },
            Op::EndObservation { .. } => {
                observations.end(word(0)?);
                return Ok(());
            },
            Op::Release { .. } => {
                let owner = ActivationIdentity::from_raw(word(0)?)
                    .ok_or_else(|| fault("invalid visualization resource owner"))?;
                let update = ActivationIdentity::from_raw(word(1)?)
                    .ok_or_else(|| fault("invalid visualization update"))?;
                if let Some(state) = publisher
                    && gate_owner(state) == Some(owner)
                {
                    state.release(owner, update);
                }
                None
            },
            Op::Owner => {
                let owner = if authorized || provider.is_some() {
                    gate_owner(publisher.get_or_insert_with(Publisher::new))
                } else {
                    None
                };
                Some(vec![
                    owner.map_or(0, ActivationIdentity::get),
                    u64::from(owner.is_some()),
                ])
            },
            Op::AcquirePublisherGate => {
                if !authorized {
                    let Some(owner) = provider else {
                        observations.invalidate();
                        return put_resource_results(self, image, slots, results, &[0, 0], source);
                    };
                    if owner.native_resource_lease().is_none() {
                        return Err(fault(
                            "the compile-time execution's native resource scope is retired",
                        ));
                    }
                }
                let state = publisher.get_or_insert_with(Publisher::new);
                let owner = gate_owner(state).expect("admitted publisher");
                let update = state.acquire(owner);
                Some(vec![
                    update.map_or(0, ActivationIdentity::get),
                    u64::from(update.is_some()),
                ])
            },
            Op::ConnectPublisherWriter { .. } => {
                let access = self.channel_access(product, custody, publisher.as_deref());
                let state = publisher
                    .as_mut()
                    .filter(|state| authorized && state.in_update())
                    .ok_or_else(|| fault("a publisher writer requires an active update"))?;
                let name = *operands
                    .first()
                    .ok_or_else(|| fault("missing publisher channel name"))?;
                let name = self
                    .descriptor_inputs(access)
                    .machine
                    .read_text_operand(image, slots, name)?;
                Some(match state.connect(&name) {
                    Some(id) => vec![state.token.get(), id.get()],
                    None => vec![0, 0],
                })
            },
            Op::ChannelOpen { .. } => {
                let scope = direct(self)?;
                let access = self.channel_access(product, custody, publisher.as_deref());
                let name = *operands
                    .first()
                    .ok_or_else(|| fault("missing channel name"))?;
                let name = self
                    .descriptor_inputs(access)
                    .machine
                    .read_text_operand(image, slots, name)?;
                let extent = word(1)? as i64;
                if let Some(channel) = OwnedChannel::open(&name, extent) {
                    let id = scope
                        .register_with_custody(NativeResource::Channel(channel), custody)
                        .map_err(|_| fault("cannot register a channel in a retired execution"))?;
                    Some(vec![scope.identity.0.get(), id.get()])
                } else {
                    Some(vec![0, 0])
                }
            },
            Op::ChannelStep { .. } | Op::ChannelAlive { .. } | Op::ChannelRelease { .. } => {
                let owner = word(0)?;
                let id = word(1)?;
                // The caller removes a closed channel from its own store.
                let apply = |channel: &mut OwnedChannel| -> Result<Option<Vec<u64>>, super::Fault> {
                    match operation {
                        Op::ChannelStep { .. } => Ok(Some(channel.step_guest(
                            &self.memory,
                            ActivationIdentity::from_raw(owner).expect("authenticated owner"),
                        )?)),
                        Op::ChannelAlive { .. } => Ok(Some(vec![channel.alive() as u32 as u64])),
                        Op::ChannelRelease { .. } => {
                            let &(slot, _, 1) = operands
                                .get(2)
                                .ok_or_else(|| fault("missing channel reset flag"))?
                            else {
                                return Err(fault("invalid channel reset flag"));
                            };
                            if slots.bytes(slot, 1)?[0] != 0 {
                                if !channel.listener {
                                    return Err(fault("only a listener can reset its peer"));
                                }
                                channel.reset();
                                return Ok(Some(vec![]));
                            }
                            Ok(None)
                        },
                        _ => unreachable!(),
                    }
                };
                if let Some(state) = publisher
                    .as_mut()
                    .filter(|state| state.token.get() == owner)
                {
                    if !authorized || !state.in_update() {
                        return Err(fault("a publisher writer requires an active update"));
                    }
                    let (_, channel) = state
                        .writer
                        .as_mut()
                        .filter(|(key, _)| key.get() == id)
                        .ok_or_else(|| fault("publisher writer is no longer live"))?;
                    let values = apply(channel)?;
                    if values.is_none() {
                        state.writer = None;
                    }
                    values
                } else {
                    let scope = direct(self)?;
                    if owner != scope.identity.0.get() {
                        return Err(fault("channel belongs to another execution"));
                    }
                    let mut state = scope
                        .state
                        .lock()
                        .expect("native resource scope is not poisoned");
                    let index = state
                        .resources
                        .iter()
                        .position(|(key, _)| key.get() == id)
                        .ok_or_else(|| fault("channel is no longer live"))?;
                    let values = match &mut state.resources[index].1 {
                        NativeResource::Channel(channel) => apply(channel)?,
                        #[cfg(test)]
                        _ => return Err(fault("resource is not a channel")),
                    };
                    if values.is_none() {
                        let (_, channel) = state.resources.remove(index);
                        drop(state);
                        drop(channel);
                    }
                    values
                }
            },
        };
        // All other operations may have used a native provider.
        observations.invalidate();
        if let Some(values) = result {
            put_resource_results(self, image, slots, results, &values, source)?;
        }
        Ok(())
    }
}

pub(super) fn put_resource_results(
    machine: &mut super::Machine,
    image: &super::Image<'_>,
    slots: &mut super::exec::SlotWindow<'_>,
    results: &[(super::decode::Slot, jai_semantic_model::TypeId, u32)],
    values: &[u64],
    source: Option<jai_jir::SourceSpan>,
) -> Result<(), super::Fault> {
    if results.len() != values.len() {
        return Err(super::Fault::new(
            "an execution-resource operation returned the wrong result count",
        )
        .at_source(source));
    }
    for ((slot, ty, size), value) in results.iter().copied().zip(values) {
        let kind = machine.kind(image, ty)?;
        // ChannelStep returns a lease-local guest address, not a native
        // pointer or relocatable storage. Keep the tag after view revocation.
        if kind == super::decode::Kind::Pointer && *value != 0 {
            slots.write_interpretation(
                slot,
                *value,
                super::ReferenceInterpretation::OpaqueAddress,
            )?;
            continue;
        }
        let size = size as usize;
        let bytes = value.to_le_bytes();
        let representation = jai_memory::Representation::initialized(&bytes[..size])
            .map_err(|error| super::Fault::new(error.to_string()).at_source(source))?;
        slots.put(slot, kind, &representation)?;
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    #[test]
    fn retired_scope_accepts_only_its_issued_callback_custody() {
        let scope = Arc::new(NativeResourceScope::default());
        let foreign = Arc::new(NativeResourceScope::default());
        let callback = scope.callback_custody().unwrap();
        let other = foreign.callback_custody().unwrap();
        let ordinary = scope.lease().unwrap();
        scope.retire();
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let probe = |id| {
            NativeResource::Probe(DropProbe {
                id,
                dropped: Arc::clone(&dropped),
            })
        };
        drop(scope.register(probe(1)).unwrap_err());
        drop(
            scope
                .register_with_custody(probe(2), Some(&ordinary))
                .unwrap_err(),
        );
        drop(
            scope
                .register_with_custody(probe(3), Some(&other))
                .unwrap_err(),
        );
        scope
            .register_with_custody(probe(4), Some(&callback))
            .unwrap();
        assert!(scope.lease().is_none());
        assert!(scope.callback_custody().is_none());
        assert_eq!(*dropped.lock().unwrap(), [1, 2, 3]);
        drop(ordinary);
        assert_eq!(*dropped.lock().unwrap(), [1, 2, 3]);
        drop(callback);
        assert_eq!(*dropped.lock().unwrap(), [1, 2, 3, 4]);
    }

    #[test]
    fn callback_custody_preserves_resources_without_prolonging_ordinary_admission() {
        let scope = Arc::new(NativeResourceScope::default());
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let probe = |id| {
            NativeResource::Probe(DropProbe {
                id,
                dropped: Arc::clone(&dropped),
            })
        };
        scope.register(probe(1)).unwrap();
        let second_resource = scope.register(probe(2)).unwrap();
        let first = scope.lease().unwrap();
        let second = scope.lease().unwrap();
        let registration = Arc::new(scope.callback_custody().unwrap());
        let activation = Arc::clone(&registration);
        first.request_retirement();
        drop(first);
        let third = scope
            .lease()
            .expect("a waiting ordinary run keeps admission open");
        drop(second);
        let fourth = scope
            .lease()
            .expect("an admitted replacement run keeps admission open");
        drop(third);
        assert!(!scope.is_retired());
        assert!(dropped.lock().unwrap().is_empty());
        drop(fourth);
        assert!(scope.is_retired());
        assert!(scope.lease().is_none());
        assert!(scope.callback_custody().is_none());
        assert!(dropped.lock().unwrap().is_empty());
        drop(scope.register(probe(3)).unwrap_err());
        assert_eq!(*dropped.lock().unwrap(), [3]);
        assert!(scope.release(second_resource));
        assert!(!scope.release(second_resource));
        assert_eq!(*dropped.lock().unwrap(), [3, 2]);
        drop(registration);
        assert_eq!(*dropped.lock().unwrap(), [3, 2]);
        drop(activation);
        assert_eq!(*dropped.lock().unwrap(), [3, 2, 1]);
    }

    #[test]
    fn dropping_failed_setup_claims_does_not_close_an_unretired_scope() {
        let scope = Arc::new(NativeResourceScope::default());
        let dropped = Arc::new(Mutex::new(Vec::new()));
        scope
            .register(NativeResource::Probe(DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            }))
            .unwrap();
        drop(scope.lease().unwrap());
        drop(scope.callback_custody().unwrap());
        assert!(!scope.is_retired());
        assert!(dropped.lock().unwrap().is_empty());
        let run = scope.lease().unwrap();
        run.request_retirement();
        drop(run);
        assert!(scope.is_retired());
        assert_eq!(*dropped.lock().unwrap(), [1]);
    }

    #[test]
    fn terminal_retirement_waits_for_the_last_lease_and_rejects_new_ones() {
        super::super::tests::run_isolated(
            &jai_test_support::child_test_path!(
                terminal_retirement_waits_for_the_last_lease_and_rejects_new_ones
            ),
            check_last_lease,
        );
    }

    fn check_last_lease() {
        let scope = Arc::new(NativeResourceScope::default());
        let mapping = anonymous_mapping();
        let address = mapping.base_address().as_ptr() as usize;
        let id = scope.register(NativeResource::Mapping(mapping)).unwrap();
        let lease = scope.lease().unwrap();

        scope.retire();
        assert!(scope.lease().is_none());
        assert_eq!(scope.resource_count(), 1);
        assert!(is_mapped(address));

        drop(lease);
        assert!(!is_mapped(address));
        assert!(!scope.release(id));
    }

    #[test]
    fn explicit_release_and_terminal_retirement_drop_a_resource_once() {
        let scope = NativeResourceScope::default();
        let dropped = Arc::new(Mutex::new(Vec::new()));
        let id = scope
            .register(NativeResource::Probe(DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            }))
            .unwrap();
        assert!(scope.release(id));
        assert!(!scope.release(id));
        assert_eq!(*dropped.lock().unwrap(), [1]);
        scope.retire();
        assert_eq!(*dropped.lock().unwrap(), [1]);
    }

    #[test]
    fn resources_retire_in_reverse_registration_order() {
        let scope = NativeResourceScope::default();
        let dropped = Arc::new(Mutex::new(Vec::new()));
        scope
            .register(NativeResource::Probe(DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            }))
            .unwrap();
        scope
            .register(NativeResource::Probe(DropProbe {
                id: 2,
                dropped: Arc::clone(&dropped),
            }))
            .unwrap();
        scope.retire();
        assert_eq!(*dropped.lock().unwrap(), [2, 1]);
    }

    #[test]
    fn retiring_scope_unmaps_owned_mapping() {
        super::super::tests::run_isolated(
            &jai_test_support::child_test_path!(retiring_scope_unmaps_owned_mapping),
            check_scope_unmap,
        );
    }

    fn check_scope_unmap() {
        let scope = NativeResourceScope::default();
        let mapping = anonymous_mapping();
        let address = mapping.base_address().as_ptr() as usize;
        scope.register(NativeResource::Mapping(mapping)).unwrap();
        assert!(is_mapped(address));
        scope.retire();
        assert!(!is_mapped(address));
    }

    pub(in crate::machine) fn anonymous_mapping() -> SharedMapping {
        let length = NonZeroUsize::new(4096).unwrap();
        #[cfg(unix)]
        // SAFETY: the null hint, nonzero extent and anonymous flags require no fd.
        let pointer = unsafe {
            let pointer = libc::mmap(
                std::ptr::null_mut(),
                length.get(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_ANONYMOUS,
                -1,
                0,
            );
            assert_ne!(
                pointer,
                libc::MAP_FAILED,
                "{}",
                std::io::Error::last_os_error()
            );
            pointer
        };
        #[cfg(windows)]
        let pointer = {
            use std::os::windows::io::{FromRawHandle, OwnedHandle};

            use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
            use windows_sys::Win32::System::Memory::{
                CreateFileMappingW, FILE_MAP_WRITE, MapViewOfFile, PAGE_READWRITE,
            };
            // SAFETY: an unnamed page-file-backed mapping needs no file, name
            // or security descriptor. Its size fits the low DWORD.
            let handle = unsafe {
                CreateFileMappingW(
                    INVALID_HANDLE_VALUE,
                    std::ptr::null(),
                    PAGE_READWRITE,
                    0,
                    length.get().try_into().unwrap(),
                    std::ptr::null(),
                )
            };
            assert!(!handle.is_null(), "{}", std::io::Error::last_os_error());
            // SAFETY: CreateFileMappingW returned a fresh owned handle.
            let owner = unsafe { OwnedHandle::from_raw_handle(handle) };
            // SAFETY: handle is live and the requested writable view fits it.
            let view = unsafe { MapViewOfFile(handle, FILE_MAP_WRITE, 0, 0, length.get()) };
            assert!(!view.Value.is_null(), "{}", std::io::Error::last_os_error());
            // The mapped view owns its own reference to the mapping object.
            drop(owner);
            view.Value
        };
        let pointer = NonNull::new(pointer.cast()).unwrap();
        // SAFETY: the OS returned the base of a live mapping of exactly length.
        unsafe { SharedMapping::from_raw_parts(pointer, length) }
    }

    #[cfg(target_os = "linux")]
    pub(in crate::machine) fn is_mapped(address: usize) -> bool {
        let mut residency = 0;
        // SAFETY: mincore probes one page without dereferencing address;
        // its one-byte output is writable.
        let status = unsafe { libc::mincore(address as *mut _, 1, &raw mut residency) };
        if status != 0 {
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::ENOMEM)
            );
        }
        status == 0
    }

    #[cfg(target_os = "macos")]
    pub(in crate::machine) fn is_mapped(address: usize) -> bool {
        // SAFETY: the address is page-aligned. msync probes the anonymous
        // view without dereferencing it. Unlike Darwin's mincore, it reports
        // an unmapped page as ENOMEM.
        let status = unsafe { libc::msync(address as *mut _, 1, libc::MS_ASYNC) };
        if status != 0 {
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::ENOMEM)
            );
        }
        status == 0
    }

    #[cfg(windows)]
    pub(in crate::machine) fn is_mapped(address: usize) -> bool {
        use windows_sys::Win32::System::Memory::{
            MEM_MAPPED, MEMORY_BASIC_INFORMATION, VirtualQuery,
        };
        let mut info = MEMORY_BASIC_INFORMATION::default();
        // SAFETY: VirtualQuery probes one address without dereferencing it;
        // info is writable for the supplied structure size.
        let size = unsafe {
            VirtualQuery(
                address as *const _,
                &mut info,
                size_of::<MEMORY_BASIC_INFORMATION>(),
            )
        };
        assert_eq!(
            size,
            size_of::<MEMORY_BASIC_INFORMATION>(),
            "{}",
            std::io::Error::last_os_error()
        );
        info.Type == MEM_MAPPED
    }

    // Serialize tests using the process-wide publisher gate.
    pub(in crate::machine) static GATE_TEST: Mutex<()> = Mutex::new(());

    pub(in crate::machine) fn gate_held() -> bool {
        publisher_gate().lock().unwrap().is_some()
    }

    pub(in crate::machine) fn assert_gate_free() {
        assert!(publisher_gate().lock().unwrap().is_none());
    }

    #[test]
    fn publisher_gate_is_released_when_its_execution_owner_retires() {
        let _guard = GATE_TEST.lock().unwrap();
        let mut first = Publisher::new();
        let mut next = Publisher::new();
        let _update = first.acquire(first.token).expect("gate is initially free");
        assert!(next.acquire(next.token).is_none());
        drop(first);
        let _second = next
            .acquire(next.token)
            .expect("retirement releases the gate");
        assert!(reserve_publisher_gate(ActivationIdentity::fresh()).is_none());
        drop(next);
        assert_gate_free();
    }

    #[test]
    fn publisher_reserves_a_live_writer_between_updates_only() {
        let _guard = GATE_TEST.lock().unwrap();
        let name = format!("jai-vm-publisher-{}", std::process::id());
        let name = name.as_bytes();
        let mut first = Publisher::new();
        let mut next = Publisher::new();
        assert!(first.connect(name).is_none());
        let failed = first.acquire(first.token).unwrap();
        assert!(first.connect(b"").is_none());
        first.release(first.token, failed);
        assert_gate_free();
        let _listener = OwnedChannel::open(name, 4176).unwrap();
        let initial = first.acquire(first.token).unwrap();
        let id = first.connect(name).unwrap();
        first.release(first.token, initial);
        assert!(!first.in_update());
        assert!(next.acquire(next.token).is_none());
        let resumed = first.acquire(first.token).unwrap();
        assert_eq!(first.writer.as_ref().unwrap().0, id);
        first.release(first.token, initial);
        assert!(
            first.in_update(),
            "an old release cannot finish a later update"
        );
        first.writer = None;
        assert!(next.acquire(next.token).is_none());
        first.release(first.token, resumed);
        let _update = next.acquire(next.token).unwrap();
        assert_ne!(first.token, next.token);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn channel_stages_fragmented_offers_and_distinguishes_wait_error_and_busy() {
        use std::io::Write;
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::net::{SocketAddr, UnixListener};

        let name = format!("jai-vm-offer-{}", std::process::id());
        // SAFETY: geteuid has no caller-side preconditions.
        let uid = unsafe { libc::geteuid() };
        let endpoint = SocketAddr::from_abstract_name(format!("{name}.{uid}").as_bytes()).unwrap();
        let listener = UnixListener::bind_addr(&endpoint).unwrap();
        listener.set_nonblocking(true).unwrap();
        for (prefix, status) in [(b"JSMC", 3), (b"JSXX", -1)] {
            let mut writer = OwnedChannel::open(name.as_bytes(), 0).unwrap();
            let (mut peer, _) = listener.accept().unwrap();
            let waiting = (0, std::ptr::null_mut(), 0);
            assert_eq!(writer.step(), waiting);
            peer.write_all(prefix).unwrap();
            assert_eq!(writer.step(), waiting);
            let mut suffix = [0; 20];
            suffix[0] = 1;
            suffix[4] = 1;
            peer.write_all(&suffix).unwrap();
            assert_eq!(writer.step(), (status, std::ptr::null_mut(), 0));
        }
        let mut writer = OwnedChannel::open(name.as_bytes(), 0).unwrap();
        drop(listener.accept().unwrap());
        assert_eq!(writer.step(), (-1, std::ptr::null_mut(), 0));
    }

    pub(in crate::machine) fn open_listener(name: &[u8]) -> bool {
        OwnedChannel::open(name, 4176).is_some()
    }

    #[test]
    fn channel_listener_survives_callback_custody_then_reopens() {
        let name = format!("jai-callback-channel-{}", std::process::id());
        let name = name.as_bytes();
        let scope = Arc::new(NativeResourceScope::default());
        let callback = scope.callback_custody().unwrap();
        scope.retire();
        let listener = OwnedChannel::open(name, 4176).unwrap();
        scope
            .register_with_custody(NativeResource::Channel(listener), Some(&callback))
            .unwrap();
        assert!(OwnedChannel::open(name, 4176).is_none());
        drop(callback);
        assert!(OwnedChannel::open(name, 4176).is_some());
    }
}
