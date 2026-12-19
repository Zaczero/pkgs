//! Compilation-wide defaults with independently counted execution budgets.

mod workers;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, RwLock};

pub(crate) use workers::PublishedFailure;

/// Cancellation has no native wait handle. A dropped sole sender is the
/// signal; every check and phase of an operation shares its original start.
pub(crate) fn wait_for_signal(
    signal: &std::sync::mpsc::Receiver<()>,
    start: std::time::Instant,
    timeout: Option<std::time::Duration>,
    budget: Option<&crate::VmExecutionBudget>,
) -> Result<bool, crate::machine::Fault> {
    use std::sync::mpsc::RecvTimeoutError;
    loop {
        if let Some(budget) = budget {
            budget
                .poll()
                .map_err(crate::machine::Fault::execution_budget)?;
        }
        let mut interval = std::time::Duration::from_millis(20);
        if let Some(timeout) = timeout {
            interval = interval.min(timeout.saturating_sub(start.elapsed()));
        }
        if let Some(deadline) = budget.and_then(|b| b.0.deadline) {
            interval = interval.min(deadline.saturating_duration_since(std::time::Instant::now()));
        }
        match signal.recv_timeout(interval) {
            Err(RecvTimeoutError::Timeout) => {
                if timeout.is_some_and(|limit| start.elapsed() >= limit) {
                    return Ok(false);
                }
            },
            Err(RecvTimeoutError::Disconnected) => return Ok(true),
            Ok(()) => unreachable!("signal by dropping the only sender"),
        }
    }
}

/// Creator-thread custody for all native callback registrations in a compilation.
#[derive(Default)]
pub struct CompilationExecution {
    policy: Arc<CompilationExecutionPolicy>,
    registrations: std::cell::RefCell<Vec<RegisteredCallback>>,
    services: crate::CompilerServices,
    native_threads: std::cell::RefCell<Vec<crate::machine::native_activation::NativeThread>>,
    guest_segments: Arc<crate::machine::native_activation::GuestSegments>,
    causal_clock: Arc<jai_engine::ExecutionCausalClock>,
}

struct RegisteredCallback {
    registration: jai_ffi::CallbackRegistration,
    source: std::sync::Weak<crate::machine::MachineWorld>,
}

impl CompilationExecution {
    pub fn new(policy: Arc<CompilationExecutionPolicy>) -> Self {
        Self::with_services(policy, crate::CompilerServices::default())
    }

    pub(crate) fn for_session(options: CompileTimeExecutionOptions) -> Self {
        Self::with_services(
            Arc::new(CompilationExecutionPolicy::for_session(options)),
            crate::CompilerServices::for_session(),
        )
    }

    fn with_services(
        policy: Arc<CompilationExecutionPolicy>,
        services: crate::CompilerServices,
    ) -> Self {
        Self {
            policy,
            registrations: Default::default(),
            services,
            native_threads: Default::default(),
            guest_segments: Default::default(),
            causal_clock: Default::default(),
        }
    }

    pub fn policy(&self) -> &Arc<CompilationExecutionPolicy> {
        &self.policy
    }

    pub fn services(&self) -> &crate::CompilerServices {
        &self.services
    }

    /// Advisory preparation check; actual entry atomically acquires the segment.
    pub fn guest_segment_available(&self) -> bool {
        self.guest_segments.available()
    }

    pub(crate) fn guest_segments(&self) -> &Arc<crate::machine::native_activation::GuestSegments> {
        &self.guest_segments
    }

    /// Derive a scheduled domain from the compiler's actual selected source
    /// priority. Entry is recorded by its original native execution owner.
    pub fn source_execution_domain(
        &self,
        priority: jai_engine::EffectOrderKey,
    ) -> Arc<jai_engine::ExecutionCausalDomain> {
        self.causal_clock.source_domain(priority)
    }

    /// An explicit native invocation is an external observation, not a parser
    /// position. Callback admission uses this same compilation clock.
    pub fn native_execution_context(
        &self,
    ) -> Result<crate::machine::NativeExecutionContext, crate::machine::Fault> {
        self.causal_clock
            .observe_native_entry()
            .map(crate::machine::NativeExecutionContext::Scheduled)
            .map_err(crate::machine::Fault::new)
    }

    pub(crate) fn causal_clock(&self) -> &Arc<jai_engine::ExecutionCausalClock> {
        &self.causal_clock
    }

    pub(crate) fn retain_callback(
        &self,
        registration: jai_ffi::CallbackRegistration,
        world: &Arc<crate::machine::MachineWorld>,
    ) {
        self.registrations.borrow_mut().push(RegisteredCallback {
            registration,
            source: Arc::downgrade(world),
        });
    }

    pub(crate) fn retains_callback_source(
        &self,
        world: &Arc<crate::machine::MachineWorld>,
    ) -> bool {
        let selected = Arc::downgrade(world);
        self.registrations
            .borrow()
            .iter()
            .any(|callback| callback.source.ptr_eq(&selected))
            || self
                .policy
                .callback_state()
                .workers
                .iter()
                .any(|worker| Arc::ptr_eq(&worker.source.world, world))
    }

    pub(crate) fn retain_native_thread(
        &self,
        thread: crate::machine::native_activation::NativeThread,
    ) {
        self.native_threads.borrow_mut().push(thread);
    }

    pub(crate) fn claim_native_thread(
        &self,
        input: &crate::machine::UnenteredActivation,
        entry: &Arc<crate::machine::native_activation::NativeEntry>,
    ) -> Option<crate::machine::native_activation::NativeOwner> {
        self.native_threads
            .borrow()
            .iter()
            .find_map(|thread| thread.claim(input, entry))
    }

    /// Seal new callback admission while keeping source/query routes alive for
    /// callbacks already admitted. The driver drains those through its normal pump.
    pub fn begin_callback_shutdown(&self) {
        self.policy.begin_callback_shutdown();
    }

    /// After admission closes, observe whether all admitted callback bodies
    /// returned. FFI bridge retirement is a separate, stronger completion.
    pub fn callbacks_quiescent(&self) -> bool {
        self.policy.callbacks_quiescent()
    }

    /// Close service admission before releasing creator-local FFI custody.
    /// Call without a held VM baton or an active creator-thread callback.
    pub fn finish_callbacks(&self) {
        self.begin_callback_shutdown();
        let pending = self.services.close();
        let native_threads = std::mem::take(&mut *self.native_threads.borrow_mut());
        for thread in &native_threads {
            thread.request_shutdown();
        }
        self.policy.finish_callbacks();
        self.policy.drain_workers();
        let mut panic = None;
        for thread in native_threads {
            if let Err(payload) = thread.join()
                && panic.is_none()
            {
                panic = Some(payload);
            }
        }
        let registrations = std::mem::take(&mut *self.registrations.borrow_mut());
        let waits: Vec<_> = registrations
            .into_iter()
            .filter_map(|callback| match callback.registration.unregister() {
                jai_ffi::CallbackRetirement::Quiescent => None,
                jai_ffi::CallbackRetirement::Pending(wait) => Some(wait),
            })
            .collect();
        for wait in waits {
            wait.wait();
        }
        drop(pending);
        if let Some(payload) = panic {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Drop for CompilationExecution {
    fn drop(&mut self) {
        self.finish_callbacks();
    }
}

/// CTFE resource policy. Neither limit is enabled by default.
#[derive(Clone, Debug, Default)]
pub struct CompileTimeExecutionOptions {
    pub max_instructions: Option<u64>,
    pub deadline: Option<std::time::Instant>,
}

/// Shared by the compilation driver and every machine it admits before checking.
#[derive(Debug)]
pub struct CompilationExecutionPolicy {
    options: RwLock<CompileTimeExecutionOptions>,
    arithmetic: jai_engine::RuntimeCheckMode,
    supervise_callbacks: bool,
    cancellation: crate::VmExecutionCancellation,
    cleanup_failures: Mutex<Vec<crate::machine::Fault>>,
    callbacks: Mutex<CallbackServices>,
    callback_quiescent: Condvar,
}

#[derive(Debug, Default)]
struct CallbackServices {
    workers: Vec<workers::Worker>,
    retired: bool,
    active: usize,
    failures: VecDeque<CallbackFailure>,
    output: VecDeque<CallbackOutput>,
}

/// An output request captured during a callback, retaining its source and world
/// until the exact invocation or the compilation takes custody of delivery.
pub(crate) struct CallbackOutput {
    pub(crate) output: DeferredOutput,
    pub(crate) callback: Arc<crate::machine::ExecutableInputProduct>,
    pub(crate) world: Arc<crate::machine::MachineWorld>,
}

impl std::fmt::Debug for CallbackOutput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CallbackOutput")
            .field("output", &self.output)
            .field("callback", &self.callback)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct DeferredOutput {
    pub(crate) request: jai_comptime_protocol::HostEffectRequest,
    pub(crate) trace: Vec<crate::machine::ExecutionSite>,
}

pub(crate) struct CallbackActivation(Arc<CompilationExecutionPolicy>);

impl Drop for CallbackActivation {
    fn drop(&mut self) {
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.0.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        callbacks.active -= 1;
        if callbacks.active == 0 {
            self.0.callback_quiescent.notify_all();
        }
    }
}

/// A callback outcome retained independently of compile-time job publication.
pub enum CallbackCause {
    Fault(crate::machine::Fault),
    Exit(i32),
    Panic(Box<dyn std::any::Any + Send>),
}

impl std::fmt::Debug for CallbackCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fault(fault) => formatter.debug_tuple("Fault").field(fault).finish(),
            Self::Exit(code) => formatter.debug_tuple("Exit").field(code).finish(),
            Self::Panic(payload) => formatter
                .debug_tuple("Panic")
                .field(&panic_message(payload))
                .finish(),
        }
    }
}

impl std::fmt::Display for CallbackCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fault(fault) => formatter.write_str(&fault.message),
            Self::Exit(code) => write!(formatter, "exited with status {code}"),
            Self::Panic(payload) => write!(formatter, "panicked: {}", panic_message(payload)),
        }
    }
}

pub(crate) fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> &str {
    payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&'static str>().copied())
        .unwrap_or("non-string panic payload")
}

pub struct CallbackFailure {
    pub callback: std::sync::Arc<crate::machine::ExecutableInputProduct>,
    pub registration: Option<crate::machine::ExecutionSite>,
    pub trace: Vec<crate::machine::ExecutionSite>,
    pub cause: CallbackCause,
    // Keep memory and native claims until the compilation consumes the outcome.
    pub(crate) _world: std::sync::Arc<crate::machine::MachineWorld>,
}

impl std::fmt::Debug for CallbackFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CallbackFailure")
            .field("callback", &self.callback)
            .field("registration", &self.registration)
            .field("trace", &self.trace)
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl Default for CompilationExecutionPolicy {
    fn default() -> Self {
        Self::new(CompileTimeExecutionOptions::default())
    }
}

impl CompilationExecutionPolicy {
    pub fn new(options: CompileTimeExecutionOptions) -> Self {
        Self {
            options: RwLock::new(options),
            arithmetic: jai_engine::BuildOptions::default()
                .commonly_propagated
                .arithmetic_overflow_check
                .into(),
            supervise_callbacks: false,
            cancellation: crate::VmExecutionCancellation::default(),
            cleanup_failures: Mutex::new(Vec::new()),
            callbacks: Mutex::new(CallbackServices::default()),
            callback_quiescent: Condvar::new(),
        }
    }

    /// Interrupt all session budgets when a callback failure is published.
    /// Without an instruction limit these budgets poll but do not count work.
    /// Raw VM users of `new` retain independent callback outcomes and metrics.
    pub(crate) fn for_session(options: CompileTimeExecutionOptions) -> Self {
        Self {
            supervise_callbacks: true,
            ..Self::new(options)
        }
    }

    /// True once a supervised callback failure was published, even after drain.
    pub fn callback_failed(&self) -> bool {
        self.cancellation.callback_failed()
    }

    /// Configure subsequent activations when adopting an already-checked source.
    /// Existing executions retain their original limits and counters.
    pub fn configure(&self, options: CompileTimeExecutionOptions) {
        *self
            .options
            .write()
            .unwrap_or_else(|error| error.into_inner()) = options;
    }

    pub fn budget(&self) -> crate::VmExecutionBudget {
        let options = self
            .options
            .read()
            .unwrap_or_else(|error| error.into_inner());
        crate::VmExecutionBudget::with_accounting(
            options.max_instructions,
            options.deadline,
            Some(self.cancellation.clone()),
            !self.supervise_callbacks,
        )
    }

    pub fn deadline(&self) -> Option<std::time::Instant> {
        self.options
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .deadline
    }

    pub fn arithmetic(&self) -> jai_engine::RuntimeCheckMode {
        self.arithmetic
    }

    pub fn cancel(&self) {
        self.cancellation.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Retain a failed owned cleanup for terminal compilation reporting.
    /// Reporting does not revoke earlier results or replay their effects.
    pub fn record_cleanup_failure(&self, fault: crate::machine::Fault) {
        jai_ffi::lock_preserving_errno(&self.cleanup_failures)
            .unwrap_or_else(|error| error.into_inner())
            .push(fault);
    }

    /// Take cleanup failures retained while another failure was unwinding.
    pub fn take_cleanup_failures(&self) -> Vec<crate::machine::Fault> {
        std::mem::take(
            &mut *jai_ffi::lock_preserving_errno(&self.cleanup_failures)
                .unwrap_or_else(|error| error.into_inner()),
        )
    }

    /// A serial session has one output consumer for all callbacks. An
    /// explicit VM driver instead serves reentry output on its own native run.
    pub(crate) fn session_output(&self) -> bool {
        self.supervise_callbacks
    }

    pub(crate) fn record_callback_failure(&self, failure: CallbackFailure) {
        use crate::machine::{ExecutionTermination, FaultKind};

        // An interrupted service is unwinding the original failure, not
        // publishing another one. Keep independent faults, exits and panics.
        if self.callback_failed()
            && let CallbackCause::Fault(fault) = &failure.cause
            && matches!(
                fault.kind,
                FaultKind::Terminated(ExecutionTermination::CallbackFailed)
            )
        {
            return;
        }
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        callbacks.failures.push_back(failure);
        if self.supervise_callbacks {
            self.cancellation.fail_callback();
        }
    }

    /// Transfer a service's output or the still-owned prefix of an unwound
    /// native invocation to the compilation, in capture order.
    pub(crate) fn record_callback_outputs(
        &self,
        outputs: impl IntoIterator<Item = CallbackOutput>,
    ) {
        let mut outputs = outputs.into_iter();
        let Some(first) = outputs.next() else {
            return;
        };
        jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner())
            .output
            .extend(std::iter::once(first).chain(outputs));
        #[cfg(test)]
        self.callback_quiescent.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn wait_for_callback_output(&self) {
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        while callbacks.output.is_empty() {
            callbacks = self
                .callback_quiescent
                .wait(callbacks)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    pub(crate) fn take_callback_output(&self) -> VecDeque<CallbackOutput> {
        std::mem::take(
            &mut jai_ffi::lock_preserving_errno(&self.callbacks)
                .unwrap_or_else(|error| error.into_inner())
                .output,
        )
    }

    /// Deliver compilation-owned callback output through the configured provider.
    /// No execution world or service-channel lock is held while the provider runs.
    pub fn perform_callback_output(
        &self,
        provider: &mut dyn jai_comptime_protocol::EffectProvider,
        effect_began: &mut dyn FnMut(),
        accepted_output: &mut dyn FnMut(&[u8]),
    ) {
        self.deliver_callback_output(|request| {
            match provider.perform(request.clone(), effect_began) {
                Ok(jai_comptime_protocol::HostEffectResult::Output { bytes_written }) => {
                    let jai_comptime_protocol::HostEffectRequest::Output { bytes, .. } = request
                    else {
                        unreachable!("deferred callback output always requests output")
                    };
                    let accepted = usize::try_from(bytes_written)
                        .unwrap_or(usize::MAX)
                        .min(bytes.len());
                    accepted_output(&bytes[..accepted]);
                    Ok(())
                },
                result => Err(crate::machine::Fault::host_effect(request, match result {
                    Err(error) => error.to_string(),
                    Ok(_) => "the provider returned a non-output reply".into(),
                })),
            }
        });
    }

    /// Drain deferred writes outside the callback lock. A failed write belongs
    /// to the callback that issued it, not to the current foreground job.
    pub fn write_callback_output(
        &self,
        mut write: impl FnMut(&[u8], bool) -> Result<(), crate::machine::Fault>,
    ) {
        self.deliver_callback_output(|request| match request {
            jai_comptime_protocol::HostEffectRequest::Output { bytes, error } => {
                write(bytes, *error)
            },
            _ => unreachable!("only output can be deferred"),
        });
    }

    fn deliver_callback_output(
        &self,
        mut deliver: impl FnMut(
            &jai_comptime_protocol::HostEffectRequest,
        ) -> Result<(), crate::machine::Fault>,
    ) {
        for output in self.take_callback_output() {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                deliver(&output.output.request)
            }));
            let (cause, trace) = match outcome {
                Ok(Ok(())) => continue,
                Ok(Err(mut fault)) => {
                    fault.capture_halt(output.output.trace.last());
                    fault.trace = output.output.trace;
                    (CallbackCause::Fault(fault), Vec::new())
                },
                Err(payload) => (CallbackCause::Panic(payload), output.output.trace),
            };
            self.record_callback_failure(CallbackFailure {
                callback: output.callback,
                registration: None,
                trace,
                cause,
                _world: output.world,
            });
        }
    }

    /// Consume retained callback failures in their publication order.
    /// In-flight dispatches retain this channel until their native entry returns.
    pub fn take_callback_failures(&self) -> VecDeque<CallbackFailure> {
        std::mem::take(
            &mut jai_ffi::lock_preserving_errno(&self.callbacks)
                .unwrap_or_else(|error| error.into_inner())
                .failures,
        )
    }

    pub(crate) fn admit_callback(self: &Arc<Self>) -> Option<CallbackActivation> {
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        if callbacks.retired {
            return None;
        }
        callbacks.active += 1;
        Some(CallbackActivation(Arc::clone(self)))
    }

    /// Publish this native callback's entry and accept its lifetime under the
    /// same admission lock as terminal shutdown. Registration must only enroll
    /// the entry in the progress router; it cannot execute guest/source work.
    /// Lock order is callback admission, then progress routing.
    pub(crate) fn admit_callback_entry<T, E>(
        self: &Arc<Self>,
        register: impl FnOnce() -> Result<T, E>,
    ) -> Result<Option<(CallbackActivation, T)>, E> {
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        if callbacks.retired {
            return Ok(None);
        }
        let entry = register()?;
        callbacks.active += 1;
        Ok(Some((CallbackActivation(Arc::clone(self)), entry)))
    }

    #[cfg(test)]
    pub(crate) fn active_callbacks(&self) -> usize {
        jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner())
            .active
    }

    /// Terminal compilation handoff, called without a held VM execution baton.
    /// Job publication and ordinary quiescence do not retire persistent services.
    pub fn finish_callbacks(&self) {
        self.begin_callback_shutdown();
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        while callbacks.active != 0 {
            callbacks = self
                .callback_quiescent
                .wait(callbacks)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    /// Close admission without blocking a driver needed by admitted callbacks.
    pub fn begin_callback_shutdown(&self) {
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        callbacks.retired = true;
        // An unfinished worker can be the sole supplier for a foreign
        // callback waiting in guest code. Don't cancel just the supplier.
        // Otherwise let admitted callbacks finish and report their own result.
        if self.supervise_callbacks && !callbacks.workers.is_empty() {
            self.cancellation.stop_workers();
        } else {
            for worker in &callbacks.workers {
                worker.budget.cancel();
            }
        }
        self.callback_quiescent.notify_all();
    }

    /// An observation of body return; use only after closing admission when
    /// making a terminal handoff decision.
    pub fn callbacks_quiescent(&self) -> bool {
        jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner())
            .active
            == 0
    }

    #[cfg(test)]
    pub(crate) fn wait_for_callbacks_retired(&self) {
        let mut callbacks = jai_ffi::lock_preserving_errno(&self.callbacks)
            .unwrap_or_else(|error| error.into_inner());
        while !callbacks.retired {
            callbacks = self
                .callback_quiescent
                .wait(callbacks)
                .unwrap_or_else(|error| error.into_inner());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callback_entry_publication_is_inside_terminal_admission() {
        let policy = Arc::new(CompilationExecutionPolicy::default());
        let (started, saw_registration) = std::sync::mpsc::channel();
        let (allow_registration, registration_allowed) = std::sync::mpsc::channel();
        let (allow_return, return_allowed) = std::sync::mpsc::channel();
        let registered = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            let entry_policy = Arc::clone(&policy);
            let published = &registered;
            let entry = scope.spawn(move || {
                let (admission, ()) = entry_policy
                    .admit_callback_entry(|| {
                        started.send(()).unwrap();
                        registration_allowed.recv().unwrap();
                        published.store(true, std::sync::atomic::Ordering::Release);
                        Ok::<_, std::convert::Infallible>(())
                    })
                    .unwrap()
                    .expect("the actual callback was admitted");
                return_allowed.recv().unwrap();
                drop(admission);
            });
            saw_registration.recv().unwrap();
            assert!(
                matches!(
                    policy.callbacks.try_lock(),
                    Err(std::sync::TryLockError::WouldBlock)
                ),
                "shutdown cannot seal admission while entry publication is outstanding"
            );
            let closing = scope.spawn(|| policy.begin_callback_shutdown());
            allow_registration.send(()).unwrap();
            closing.join().unwrap();
            assert!(registered.load(std::sync::atomic::Ordering::Acquire));
            assert_eq!(policy.active_callbacks(), 1);
            assert!(!policy.callbacks_quiescent());
            assert!(
                policy
                    .admit_callback_entry(|| -> Result<(), ()> {
                        panic!("closed admission cannot publish a new callback");
                    })
                    .unwrap()
                    .is_none()
            );
            allow_return.send(()).unwrap();
            entry.join().unwrap();
        });
        assert!(policy.callbacks_quiescent());
    }

    #[test]
    fn configuring_future_activations_preserves_existing_counters_and_shared_cancellation() {
        let policy = CompilationExecutionPolicy::new(CompileTimeExecutionOptions {
            max_instructions: Some(2),
            deadline: None,
        });
        let existing = policy.budget();
        existing.record_instruction().unwrap();
        policy.configure(CompileTimeExecutionOptions {
            max_instructions: Some(0),
            deadline: None,
        });
        let future = policy.budget();
        assert_ne!(existing.identity(), future.identity());
        existing.record_instruction().unwrap();
        assert_eq!(
            future.record_instruction(),
            Err(crate::VmExecutionBudgetError::InstructionLimitExceeded)
        );
        assert_eq!(existing.metrics().instructions, 2);
        assert_eq!(future.metrics().instructions, 1);
        policy.cancel();
        for budget in [existing, future, policy.budget()] {
            assert_eq!(budget.poll(), Err(crate::VmExecutionBudgetError::Cancelled));
        }
    }

    #[test]
    fn panic_display_retains_the_string_payload_without_debug_wrapping() {
        let cause = CallbackCause::Panic(Box::new("provider failed"));
        assert_eq!(cause.to_string(), "panicked: provider failed");
    }
}
