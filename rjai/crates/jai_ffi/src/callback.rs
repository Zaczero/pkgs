//! Process-retained C entries separate creator-local and shared native handlers.

use std::cell::{Cell, UnsafeCell};
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::{Arc, Condvar};

use jai_abi::ReturnTransport;
use jai_memory::ExecutableCode;

use crate::bridge::RegisterFrame;
use crate::{FfiError, FfiValue, LibraryLease, NativeSignature, NativeValueKind, SymbolAddress};

type Handler = dyn Fn(&[FfiValue], &mut crate::NativeFpSnapshot) -> Option<FfiValue>;
type ForeignHandler =
    dyn Fn(&[FfiValue], &mut crate::NativeFpSnapshot) -> Option<FfiValue> + Send + Sync;

struct CallbackState {
    code: ExecutableCode,
    signature: Arc<NativeSignature>,
    owner: std::thread::ThreadId,
    handler: UnsafeCell<Option<Box<Handler>>>,
    owner_depth: Cell<usize>,
    route: crate::BookkeepingMutex<CallbackRoute>,
    quiescent: Condvar,
}

struct CallbackRoute {
    retired: bool,
    active: usize,
    library_uses: Option<Arc<[LibraryLease]>>,
    foreign_thread: Option<Arc<ForeignHandler>>,
}

// SAFETY: the handler and owner_depth are accessed only by the creating thread. Other
// threads use the immutable ABI and the mutex-protected, Send + Sync route.
unsafe impl Sync for CallbackState {}

/// Owns a published callback route. Its executable bridge remains a tombstone
/// after unregister so a late native entry can safely return zero.
/// Dropping closes admission but cannot wait for in-flight callbacks; use
/// `unregister` and complete a pending retirement to release creator-owned
/// handler state after those callbacks finish.
#[must_use = "retain a callback registration until its native owner has stopped or unregistered it"]
pub struct CallbackRegistration {
    route: CallbackRouteHandle,
    retired: bool,
    _owner_thread: PhantomData<Rc<()>>,
}

impl CallbackRegistration {
    pub fn address(&self) -> SymbolAddress {
        self.route.address()
    }

    pub fn route(&self) -> CallbackRouteHandle {
        self.route
    }

    /// Retire the native entry after its owner has completed unregister/stop.
    /// An outstanding dispatch keeps its issued claims until it returns.
    pub fn unregister(mut self) -> CallbackRetirement {
        let retirement = retire(self.route.state);
        self.retired = true;
        retirement
    }
}

impl Drop for CallbackRegistration {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "drop may run inside a callback and cannot safely wait for its own claim"
    )]
    fn drop(&mut self) {
        if !self.retired {
            let _ = retire(self.route.state);
            self.retired = true;
        }
    }
}

/// A shared native entry and dependent-use route. Registration and the local
/// handler remain owned by their creating thread; retirement closes this route.
#[derive(Clone, Copy)]
pub struct CallbackRouteHandle {
    address: SymbolAddress,
    state: &'static CallbackState,
}

impl std::fmt::Debug for CallbackRouteHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CallbackRouteHandle")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl CallbackRouteHandle {
    pub fn address(&self) -> SymbolAddress {
        self.address
    }

    /// Retain a provider before handing this callback to its native owner.
    /// Each admitted dispatch retains the claims present at its entry until return.
    pub fn retain_library(&self, lease: LibraryLease) -> Result<(), FfiError> {
        let mut route = self.state.route.lock();
        if route.retired {
            return Err(FfiError::CallbackRetired);
        }
        let mut leases = route.library_uses.as_deref().unwrap_or_default().to_vec();
        if leases.iter().any(|existing| existing.same_library(&lease)) {
            return Ok(());
        }
        leases.push(lease);
        route.library_uses = Some(leases.into());
        Ok(())
    }
}

/// Whether callback dispatch had already become quiescent when unregister ran.
#[must_use = "complete a pending callback retirement after the native owner stops or joins"]
pub enum CallbackRetirement {
    Quiescent,
    Pending(CallbackRetirementWait),
}

/// A condition-based completion for callback claims already issued at
/// unregister. The registration has stopped admitting new entries.
#[must_use = "wait for in-flight callback claims before releasing their owner"]
pub struct CallbackRetirementWait {
    _owner_thread: PhantomData<Rc<()>>,
    state: &'static CallbackState,
}

impl CallbackRetirementWait {
    pub fn wait(self) {
        assert_eq!(
            std::thread::current_id(),
            self.state.owner,
            "callback custody is released by its creating thread"
        );
        assert_eq!(
            self.state.owner_depth.get(),
            0,
            "callback retirement cannot wait from inside its handler"
        );
        let mut route = self.state.route.lock();
        while route.active != 0 {
            route = self
                .state
                .quiescent
                .wait(route)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        drop(route);
        // SAFETY: unregister retired the route, all admitted dispatches have
        // returned, and this wait runs on the creating thread.
        drop(unsafe { &mut *self.state.handler.get() }.take());
    }
}

struct CallbackDispatchClaim {
    // Fields drop in order, even if the last shared handler panics. Release
    // providers after it and notify retirement only after both are gone.
    foreign_thread: Option<Arc<ForeignHandler>>,
    _library_uses: Option<Arc<[LibraryLease]>>,
    _active: ActiveDispatch,
}

struct ActiveDispatch {
    state: &'static CallbackState,
}

impl Drop for ActiveDispatch {
    fn drop(&mut self) {
        let mut route = self.state.route.lock();
        debug_assert_ne!(route.active, 0, "a callback dispatch owns one route claim");
        route.active -= 1;
        if route.active == 0 {
            self.state.quiescent.notify_all();
        }
    }
}

/// Publish a C-callable entry with an unregisterable route.
///
/// Only the creating thread invokes `handler`; another thread invokes the
/// shared `foreign_thread` with decoded ABI values. Either handler returning
/// `None` refuses that entry, answers C with zero and preserves incoming errno.
/// Returning `Some(value)` encodes the result and preserves that handler's errno.
/// Win32 last-error follows the same rule, including refusal and panic.
/// Both handlers may reenter. Panics and a mismatched result answer C with zero.
///
/// The snapshot starts with the native caller's floating-point environment.
/// Rust runs under compiler controls; handlers exchange logical state through
/// this snapshot and FP-aware native calls. Its final value is installed after
/// dispatch, including refusal or panic after an intentional state change.
pub fn callback<F, G>(
    signature: Arc<NativeSignature>,
    handler: F,
    foreign_thread: G,
) -> Result<CallbackRegistration, FfiError>
where
    F: Fn(&[FfiValue], &mut crate::NativeFpSnapshot) -> Option<FfiValue> + 'static,
    G: Fn(&[FfiValue], &mut crate::NativeFpSnapshot) -> Option<FfiValue> + Send + Sync + 'static,
{
    // Reserve the final address before assembling the self-referencing entry.
    let slot = Box::<CallbackState>::new_uninit();
    let code = crate::bridge::callback_code(slot.as_ptr().addr() as u64)?;
    let state = Box::write(slot, CallbackState {
        code,
        signature,
        owner: std::thread::current_id(),
        handler: UnsafeCell::new(Some(Box::new(handler))),
        owner_depth: Cell::new(0),
        route: crate::BookkeepingMutex::new(CallbackRoute {
            retired: false,
            active: 0,
            library_uses: Some(Arc::from([])),
            foreign_thread: Some(Arc::new(foreign_thread)),
        }),
        quiescent: Condvar::new(),
    });
    let state: &'static CallbackState = Box::leak(state);
    // Native dispatch reconstructs this shared pointer from the embedded
    // address. Expose its final provenance, not a borrow of the uninitialized slot.
    std::ptr::from_ref(state).expose_provenance();
    let address = SymbolAddress::from_raw(state.code.address() as u64)
        .expect("executable mapping has a nonnull address");
    Ok(CallbackRegistration {
        route: CallbackRouteHandle { address, state },
        retired: false,
        _owner_thread: PhantomData,
    })
}

/// Dispatch the assembly bridge's initialized register snapshot.
///
/// # Safety
/// `context` must be the retained callback state selected by the entry stub.
/// `frame` and `fp` must be aligned, live and exclusively accessible during
/// dispatch, and the native caller must satisfy the callback signature,
/// including live stack arguments and writable indirect-result storage.
pub(crate) unsafe extern "C" fn dispatch(
    context: *const (),
    frame: *mut RegisterFrame,
    fp: *mut crate::NativeFpSnapshot,
) {
    // SAFETY: the entry embeds a process-retained CallbackState. The assembly
    // frame lives for this invocation and is initialized before the call.
    let state = unsafe { &*context.cast::<CallbackState>() };
    let incoming_error = crate::errno::LastError::capture();
    // SAFETY: the assembly entry supplies an initialized, exclusive frame.
    let frame = unsafe { &mut *frame };
    // SAFETY: the native entry initialized this non-overlapping, aligned image
    // before installing compiler controls. It remains live through dispatch.
    let fp = unsafe { &mut *fp };
    // A retired tombstone needs only ABI metadata; do not touch thread-local
    // errno or callback state on its late-entry path.
    let Some(claim) = enter_callback(state) else {
        // SAFETY: dispatch's caller supplies result storage for this signature.
        unsafe { write_result(&state.signature, frame, None) };
        incoming_error.install();
        return;
    };
    let incoming_errno = crate::errno();
    let mut owner_dispatch = false;
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: dispatch's caller supplies stack arguments for this signature.
        let arguments = unsafe { decode_arguments(&state.signature, frame) };
        let handler: &Handler = if std::thread::current_id() != state.owner {
            claim
                .foreign_thread
                .as_deref()
                .expect("an admitted dispatch retains its shared handler")
        } else {
            state.owner_depth.set(state.owner_depth.get() + 1);
            owner_dispatch = true;
            // SAFETY: only the creating thread reads this handler and depth.
            // The route gate retains local custody until admitted work returns.
            let handler = unsafe { &*state.handler.get() };
            handler
                .as_deref()
                .expect("an admitted owner dispatch retains its handler")
        };
        crate::set_errno(incoming_errno);
        incoming_error.install();
        let value = handler(&arguments, fp)?;
        let last_error = crate::errno::LastError::capture();
        let errno = crate::errno();
        Some((value, errno, last_error))
    }));
    if owner_dispatch {
        state.owner_depth.set(state.owner_depth.get() - 1);
        if state.owner_depth.get() == 0 && state.route.lock().retired {
            // SAFETY: the callback is retired and no creating-thread handler
            // invocation remains active.
            drop_in_dispatch(unsafe { &mut *state.handler.get() }.take());
        }
    }
    let (value, outgoing_errno, outgoing_error) = match outcome {
        Ok(Some((value, errno, last_error))) => (Some(value), errno, last_error),
        Ok(None) => (None, incoming_errno, incoming_error),
        Err(payload) => {
            drop_in_dispatch(payload);
            (None, incoming_errno, incoming_error)
        },
    };
    // SAFETY: dispatch's caller supplies result storage for this signature.
    unsafe { write_result(&state.signature, frame, value.as_ref()) };
    drop(value);
    drop_in_dispatch(claim);
    crate::set_errno(outgoing_errno);
    outgoing_error.install();
}

// Run each user-controlled destructor separately so a panic cannot skip the
// remaining cleanup or escape into C. A new panic payload may itself panic on
// drop; leak only that secondary payload rather than recursively dropping it.
fn drop_in_dispatch<T>(value: T) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value))) {
        std::mem::forget(payload);
    }
}

fn enter_callback(state: &'static CallbackState) -> Option<CallbackDispatchClaim> {
    let mut route = state.route.lock();
    if route.retired {
        return None;
    }
    route.active += 1;
    Some(CallbackDispatchClaim {
        foreign_thread: route.foreign_thread.clone(),
        _library_uses: route.library_uses.clone(),
        _active: ActiveDispatch { state },
    })
}

fn retire(state: &'static CallbackState) -> CallbackRetirement {
    let (active, library_uses, foreign_thread) = {
        let mut route = state.route.lock();
        route.retired = true;
        (
            route.active,
            route.library_uses.take(),
            route.foreign_thread.take(),
        )
    };
    drop(foreign_thread);
    drop(library_uses);
    if std::thread::current_id() == state.owner && state.owner_depth.get() == 0 && active == 0 {
        // SAFETY: unregister is confined to the creating thread, and no
        // creating-thread handler call is currently borrowing the closure.
        drop(unsafe { &mut *state.handler.get() }.take());
    }
    if active == 0 {
        CallbackRetirement::Quiescent
    } else {
        CallbackRetirement::Pending(CallbackRetirementWait {
            state,
            _owner_thread: PhantomData,
        })
    }
}

/// Decode the register and stack arguments supplied by a native caller.
///
/// # Safety
/// Stack ranges and indirect argument objects described by the signature
/// must be live and readable for this call, with initialized non-padding bytes.
unsafe fn decode_arguments(signature: &NativeSignature, frame: &RegisterFrame) -> Vec<FfiValue> {
    signature
        .plan()
        .canonical()
        .parameters()
        .iter()
        .zip(signature.arguments())
        .enumerate()
        .map(|(index, (value, kind))| {
            let size = value.value().layout().size() as usize;
            let mut scalar = [MaybeUninit::uninit(); size_of::<crate::scalar::NativeScalar>()];
            let mut aggregate = Vec::<u8>::new();
            let bytes = match kind {
                NativeValueKind::Scalar(_) => &mut scalar[..size],
                NativeValueKind::Aggregate => {
                    aggregate.reserve_exact(size);
                    &mut aggregate.spare_capacity_mut()[..size]
                },
            };
            if let jai_abi::ParameterTransport::Indirect(copy) = value.transport() {
                let slot = crate::transfer::caller_copy_pointer(copy).address(
                    &frame.integer,
                    &frame.vector,
                    frame.stack,
                );
                // SAFETY: the register or stack slot supplies a pointer to
                // the caller's live by-value copy. Keep padding uninitialized
                // until it is normalized below.
                unsafe {
                    let source = slot.cast::<*const MaybeUninit<u8>>().read_unaligned();
                    std::ptr::copy_nonoverlapping(source, bytes.as_mut_ptr(), size);
                }
            } else {
                crate::transfer::argument(value.transport(), |range, source| {
                    let src = source.address(&frame.integer, &frame.vector, frame.stack);
                    // SAFETY: the caller supplies the stack/register object. The
                    // prepared fragment fits the private, disjoint destination.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            src.cast::<MaybeUninit<u8>>(),
                            bytes.as_mut_ptr().add(range.start),
                            range.len(),
                        );
                    }
                });
            }
            for range in signature.argument_padding(index) {
                bytes[range].fill(MaybeUninit::new(0));
            }
            // SAFETY: the transport covers all non-padding bytes, initialized
            // by the caller, and every padding range was zeroed above.
            unsafe {
                match kind {
                    NativeValueKind::Scalar(_) => {
                        FfiValue::from_native(*kind, bytes.assume_init_ref())
                    },
                    NativeValueKind::Aggregate => {
                        aggregate.set_len(size);
                        FfiValue::Aggregate(aggregate)
                    },
                }
            }
        })
        .collect()
}

/// Write a callback's direct registers or its caller-provided indirect result.
///
/// # Safety
/// If the signature uses an indirect result, the corresponding frame pointer
/// must designate a live, writable, correctly aligned result allocation with
/// no conflicting accesses for this call.
unsafe fn write_result(
    signature: &NativeSignature,
    frame: &mut RegisterFrame,
    returned: Option<&FfiValue>,
) {
    frame.returned_integer.fill(0);
    frame.returned_vector.fill(0);
    let (Some(value), Some(kind)) = (
        signature.plan().canonical().returns().first(),
        signature.result(),
    ) else {
        return;
    };
    let size = value.layout().size() as usize;
    let bytes = returned.and_then(|returned| returned.native_bytes(kind, size));
    if let Some(index) = crate::transfer::sret(signature.plan().canonical()) {
        let output = frame.integer[index] as *mut u8;
        // SAFETY: the native caller supplied storage for its declared result.
        unsafe {
            std::ptr::write_bytes(output, 0, size);
            if let Some(bytes) = bytes {
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), output, bytes.len());
            }
        }
        if let ReturnTransport::Indirect(result) = signature.plan().canonical().return_transport()
            && result.pointer_echo() == jai_abi::ReturnPointerEcho::EchoPointer
        {
            frame.returned_integer[0] = output as u64;
        }
        return;
    }
    let Some(bytes) = bytes else { return };
    if let ReturnTransport::Direct(direct) = signature.plan().canonical().return_transport() {
        let extended = crate::call::scalar_extension(&kind, bytes);
        crate::transfer::direct(direct, |range, dest| {
            let payload = extended
                .as_ref()
                .map_or_else(|| &bytes[range], |bits| bits.as_slice());
            dest.destination(
                payload.len(),
                &mut frame.returned_integer,
                &mut frame.returned_vector,
                &mut [],
            )
            .copy_from_slice(payload);
        });
    }
}

#[cfg(test)]
mod tests;
