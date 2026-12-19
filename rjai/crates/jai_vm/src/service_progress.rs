//! Owner-addressed execution progress retained across nested workspace pumps.
//!
//! The compilation owns routing and shutdown; transferable publishers expose
//! only admission to that same router while retaining each submitted input.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, PoisonError, mpsc};

pub(crate) use jai_ffi::preserving_native_errno;

use crate::machine::native_activation::{GuestWaitGuard, GuestWaitTicket};
use crate::machine::{ExecutableInputProduct, Fault, WorkspaceReply, WorkspaceRequest};

#[derive(Clone, Debug)]
pub struct CompilerServiceInput {
    pub product: Arc<ExecutableInputProduct>,
    pub request: WorkspaceRequest,
    /// Coordinator-owned snapshot for a detached compiler-message wait.
    pub message_observation: Option<jai_engine::CompilerMessageObservation>,
}

impl CompilerServiceInput {
    pub fn entered_execution(&self) -> Option<ExecutionProgressOwner> {
        self.request.entered.as_ref().map(|entry| entry.owner())
    }

    pub fn progress_owner(&self) -> Result<ExecutionProgressOwner, Fault> {
        self.entered_execution().map_or_else(
            || {
                self.owner().map(|activation| ExecutionProgressOwner {
                    workspace: self.request.identity.workspace,
                    activation,
                })
            },
            Ok,
        )
    }

    pub fn owner(&self) -> Result<crate::machine::ActivationIdentity, Fault> {
        self.product
            .compiler_service_owner()
            .ok_or_else(|| self.fault("the executable input has no Compiler service owner"))
    }

    fn fault(&self, message: &str) -> Fault {
        Fault::new(message).at_source(self.request.identity.source_span)
    }
}

/// The compilation's progress router. Each pump receives only its own owners.
pub struct CompilerServices {
    router: Arc<CompilerServiceRouter>,
}

/// The workspace and execution that own one progress route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExecutionProgressOwner {
    pub workspace: Option<crate::machine::WorkspaceIdentity>,
    pub activation: crate::machine::ActivationIdentity,
}

/// Route permissions for one source scheduling quantum. Publishing authority
/// and permission to retry a parked request are deliberately separate.
pub struct SourceProgressFrontier<'a> {
    pub owners: &'a [ExecutionProgressOwner],
    pub resumes: &'a [ExecutionProgressOwner],
    pub retry_parked: &'a [ExecutionProgressOwner],
    /// `None` leaves callback selection to the active driver; an exact
    /// retained quantum receives only its own callback observations.
    pub callbacks: Option<&'a [ExecutionProgressOwner]>,
}

/// Real queue heads observed under the router lock without taking ownership.
pub struct SourceInboxSnapshot {
    pub ready: BTreeSet<ExecutionProgressOwner>,
    pub parked_files: BTreeSet<ExecutionProgressOwner>,
    /// Still parked, but the route can recheck after a real intervening transition.
    pub retry_due: BTreeSet<ExecutionProgressOwner>,
}

/// Result of a source wait, distinguishing an unavailable supplier from closure.
pub enum SourceWait {
    Progress(ExecutionProgress),
    Blocked,
    Closed,
}

pub enum ExecutionProgress {
    /// Lifecycle progress of a real callback without a native-command owner.
    /// Admission is published before queries; guest return wakes parked pumps
    /// again. The entry reports its current state, so late notices coalesce.
    CompilationService(Arc<crate::machine::CompilationServiceActivation>),
    Compiler(Box<CompilerServiceDemand>),
    Query(Box<crate::machine::ExecutionQueryDemand>),
    /// The typed command channel and resident Activation retain the result.
    NativeReady(ExecutionProgressOwner),
    /// An operation is complete; its parked command still needs guest admission.
    Reply(ReadyExecutionReply),
}

impl ExecutionProgress {
    fn park_for_service(&mut self) -> Result<Option<Arc<GuestWaitTicket>>, Fault> {
        let (entered, guest) = match self {
            Self::Compiler(demand) => (&demand.input.request.entered, &mut demand.guest),
            Self::Query(demand) => (&demand.input.entered, &mut demand.guest),
            _ => unreachable!("only initial requests own a synchronous service wait"),
        };
        let ticket = entered
            .as_ref()
            .map(|entry| entry.park())
            .transpose()?
            .flatten();
        *guest = ticket.clone();
        Ok(ticket)
    }

    fn publication_fault(&self, open: bool) -> Fault {
        match self {
            Self::Compiler(demand) => demand.input.fault(if open {
                "the Compiler service producer is not retained by its driver"
            } else {
                "the compilation no longer admits Compiler service demands"
            }),
            Self::Query(demand) => demand.input().fault(if open {
                "the executable query producer is not retained by its driver"
            } else {
                "the compilation no longer admits executable queries"
            }),
            _ => Fault::new("the execution progress route is not admitted"),
        }
    }
}

pub enum PendingCompilerService {
    Workspace(Box<CompilerServiceInput>),
    Query(Box<crate::machine::ExecutionQueryInput>),
    WorkspaceReply(Box<UndeliveredCompilerService>),
    QueryReply(Box<crate::machine::UndeliveredExecutionQuery>),
}

/// A completed service result retained separately from permission to resume C/VM.
pub struct ReadyExecutionReply {
    payload: ReadyReplyPayload,
}

enum ReadyReplyPayload {
    Workspace(Box<ReadyReply<CompilerServiceDemand, WorkspaceReply>>),
    Query(
        Box<ReadyReply<crate::machine::ExecutionQueryDemand, crate::machine::ExecutionQueryReply>>,
    ),
}

struct ReadyReply<Demand, Reply> {
    demand: Demand,
    reply: Result<Reply, Fault>,
}

pub enum ExecutionReplyRefusal {
    Waiting(ReadyExecutionReply),
    Closed {
        reply: ReadyExecutionReply,
        fault: Fault,
    },
    Workspace(Box<UndeliveredCompilerService>),
    Query(Box<crate::machine::UndeliveredExecutionQuery>),
}

impl ReadyExecutionReply {
    fn publisher(&self) -> &CompilerServicePublisher {
        match &self.payload {
            ReadyReplyPayload::Workspace(ready) => &ready.demand.publisher,
            ReadyReplyPayload::Query(ready) => ready.demand.publisher(),
        }
    }

    pub fn requeue(self) -> Result<(), Self> {
        let publisher = self.publisher().clone();
        match publisher.publish_progress(ExecutionProgress::Reply(self)) {
            Ok(()) => Ok(()),
            Err(ExecutionProgress::Reply(reply)) => Err(reply),
            Err(_) => unreachable!("requeue preserves its ready reply"),
        }
    }

    /// Close the receiver but retain performed results and backing until the
    /// compilation observes native quiescence.
    pub fn retire(self) {
        let publisher = self.publisher().clone();
        publisher.ingress.retain_completed_reply(self.close());
    }

    pub(crate) fn query(
        demand: crate::machine::ExecutionQueryDemand,
        reply: Result<crate::machine::ExecutionQueryReply, Fault>,
    ) -> Self {
        Self {
            payload: ReadyReplyPayload::Query(Box::new(ReadyReply { demand, reply })),
        }
    }

    fn guest(&self) -> &Arc<crate::machine::native_activation::GuestWaitTicket> {
        match &self.payload {
            ReadyReplyPayload::Workspace(ready) => ready.demand.guest.as_ref(),
            ReadyReplyPayload::Query(ready) => ready.demand.guest.as_ref(),
        }
        .expect("only an actual parked native command queues a ready reply")
    }

    pub fn owner(&self) -> Result<ExecutionProgressOwner, Fault> {
        match &self.payload {
            ReadyReplyPayload::Workspace(ready) => ready.demand.input.progress_owner(),
            ReadyReplyPayload::Query(ready) => ready.demand.input().progress_owner(),
        }
    }

    fn eligible(&self) -> bool {
        self.guest().can_resume()
    }

    fn callback_source(&self) -> Option<Arc<crate::machine::CompilationServiceActivation>> {
        match &self.payload {
            ReadyReplyPayload::Query(ready) => ready.demand.input().callback_source(),
            ReadyReplyPayload::Workspace(ready) => ready
                .demand
                .input
                .request
                .entered
                .as_ref()
                .and_then(crate::machine::native_activation::EnteredExecution::service_ancestor)
                .map(Arc::clone),
        }
    }

    /// Acquire the real guest segment before waking its original receiver.
    /// Waiting retains the complete result and sender without repeating service.
    pub fn try_deliver(self) -> Result<(), ExecutionReplyRefusal> {
        match self.guest().try_resume() {
            Ok(true) => {},
            Ok(false) => return Err(ExecutionReplyRefusal::Waiting(self)),
            Err(fault) => return Err(ExecutionReplyRefusal::Closed { reply: self, fault }),
        }
        match self.payload {
            ReadyReplyPayload::Workspace(ready) => ready
                .demand
                .complete_direct(ready.reply)
                .map_err(ExecutionReplyRefusal::Workspace),
            ReadyReplyPayload::Query(ready) => ready
                .demand
                .complete_direct(ready.reply)
                .map_err(ExecutionReplyRefusal::Query),
        }
    }

    pub(crate) fn close(self) -> PendingCompilerService {
        match self.payload {
            ReadyReplyPayload::Workspace(ready) => {
                let ReadyReply { demand, reply } = *ready;
                drop(demand.completed);
                PendingCompilerService::WorkspaceReply(Box::new(UndeliveredCompilerService {
                    input: demand.input,
                    reply,
                }))
            },
            ReadyReplyPayload::Query(ready) => {
                let ReadyReply { demand, reply } = *ready;
                drop(demand.completed);
                PendingCompilerService::QueryReply(Box::new(
                    crate::machine::UndeliveredExecutionQuery {
                        input: demand.input,
                        reply,
                    },
                ))
            },
        }
    }
}

impl std::fmt::Debug for ReadyExecutionReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadyExecutionReply")
            .field("owner", &self.owner())
            .finish_non_exhaustive()
    }
}

impl Default for CompilerServices {
    fn default() -> Self {
        Self {
            router: Arc::new(CompilerServiceRouter::default()),
        }
    }
}

impl CompilerServices {
    pub(crate) fn for_session() -> Self {
        Self {
            router: Arc::new(CompilerServiceRouter {
                private_without_pump: true,
                ..Default::default()
            }),
        }
    }

    /// Actual callback executions admitted without a native-command owner.
    /// Source workspaces adopt these issued entries before servicing their routes.
    pub fn callback_services(&self) -> Vec<Arc<crate::machine::CompilationServiceActivation>> {
        let state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        state
            .callback_services
            .values()
            .filter_map(std::sync::Weak::upgrade)
            .filter(|entry| !entry.guest_returned())
            .collect()
    }

    pub fn publisher(&self) -> CompilerServicePublisher {
        CompilerServicePublisher {
            ingress: self.router.clone(),
        }
    }

    /// Retain an execution's route before it can publish progress.
    pub fn register(&self, owner: ExecutionProgressOwner) -> Result<ExecutionProgressRoute, Fault> {
        let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        if !state.open || state.cancelled.contains(&owner) || state.retired.contains(&owner) {
            return Err(Fault::new(
                "the execution progress owner is no longer admitted",
            ));
        }
        *state.routes.entry(owner).or_default() += 1;
        Ok(ExecutionProgressRoute {
            router: Arc::clone(&self.router),
            owner,
        })
    }

    /// Observe message waits without moving their unique demand,
    /// sender or route. The creator refreshes these snapshots outside the router
    /// lock before choosing other guest work; observation consumes no message.
    pub fn pending_message_waits(
        &self,
        owners: &[ExecutionProgressOwner],
    ) -> Vec<CompilerServiceInput> {
        let state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        owners
            .iter()
            .filter_map(|owner| {
                let ExecutionProgress::Compiler(demand) = state.queues.get(owner)?.front()? else {
                    return None;
                };
                matches!(
                    &demand.input.request.operation,
                    crate::machine::WorkspaceOperation::WaitForMessage
                )
                .then(|| demand.input.clone())
            })
            .collect()
    }

    pub fn try_next_for(&self, owners: &[ExecutionProgressOwner]) -> Option<ExecutionProgress> {
        self.try_next_with_frontier(owners, owners)
    }

    /// Observe eligible heads and exact routes currently parked for FILE.
    /// A subsequent dequeue rechecks the same predicates under the lock.
    pub fn observe_source_inboxes(
        &self,
        frontier: &SourceProgressFrontier<'_>,
    ) -> SourceInboxSnapshot {
        let state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        let parents = state.live_callback_parents();
        let mut snapshot = SourceInboxSnapshot {
            ready: BTreeSet::new(),
            parked_files: BTreeSet::new(),
            retry_due: BTreeSet::new(),
        };
        for owner in frontier.owners {
            if state.source_head_eligible(owner, frontier, &parents) {
                snapshot.ready.insert(*owner);
            } else if state.selectable_route(owner, &parents)
                && let Some(ExecutionProgress::Compiler(demand)) =
                    state.queues.get(owner).and_then(VecDeque::front)
                && let Some(parked_at) = demand.source_attachment_parked
            {
                snapshot.parked_files.insert(*owner);
                if parked_at != state.source_epoch {
                    snapshot.retry_due.insert(*owner);
                }
            }
        }
        snapshot
    }

    /// Record a real source transition performed by the owning workspace pump.
    /// This makes an individual parked head due for a retry, not runnable as
    /// ordinary work. Its exact owner must still select it.
    pub fn note_source_progress(&self) {
        self.router.note_source_progress();
    }

    /// Dequeue only an eligible original head. Ineligible heads remain in
    /// their own inbox; they are never removed and requeued to skip them.
    pub fn try_next_source(
        &self,
        frontier: &SourceProgressFrontier<'_>,
    ) -> Option<ExecutionProgress> {
        let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        state.take_source_for(frontier)
    }

    /// Wait for the same heads `try_next_source` could consume, and only while
    /// a route in this quantum can publish independently.
    pub fn next_source(
        &self,
        frontier: &SourceProgressFrontier<'_>,
        publishers: &[ExecutionProgressOwner],
    ) -> SourceWait {
        preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(progress) = state.take_source_for(frontier) {
                    return SourceWait::Progress(progress);
                }
                let parents = state.live_callback_parents();
                if !state.open
                    || (!frontier.owners.is_empty()
                        && frontier.owners.iter().all(|owner| {
                            !state.routes.contains_key(owner) || state.cancelled.contains(owner)
                        }))
                {
                    return SourceWait::Closed;
                }
                if !publishers.iter().any(|owner| {
                    frontier.owners.contains(owner) && state.can_publish(owner, &parents)
                }) {
                    return SourceWait::Blocked;
                }
                state = self
                    .router
                    .ready
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        })
    }

    /// Wait for a supplier, not for the already parked FILE receivers. A
    /// retained queue head is not a new event; a live empty route can publish one.
    pub fn wait_for_supplier_progress(
        &self,
        owners: &[ExecutionProgressOwner],
        publishers: &[ExecutionProgressOwner],
        resumes: &[ExecutionProgressOwner],
        attempted_callbacks: &BTreeSet<(ExecutionProgressOwner, bool)>,
    ) -> bool {
        preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if !state.open {
                    return false;
                }
                let blocked_parents = state.live_callback_parents();
                if state.has_untried_callback(attempted_callbacks, &blocked_parents) {
                    return true;
                }
                let frontier = SourceProgressFrontier {
                    owners,
                    resumes,
                    retry_parked: &[],
                    callbacks: None,
                };
                if owners
                    .iter()
                    .any(|owner| state.source_head_eligible(owner, &frontier, &blocked_parents))
                {
                    return true;
                }
                if !publishers.iter().any(|owner| {
                    owners.contains(owner) && state.can_publish(owner, &blocked_parents)
                }) {
                    return false;
                }
                state = self
                    .router
                    .ready
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        })
    }

    /// Service all supplied routes while permitting successful guest replies
    /// only for the creator driver's selected execution frontier. The original
    /// reply remains queued when its root must yield to earlier ready work.
    pub fn try_next_with_frontier(
        &self,
        owners: &[ExecutionProgressOwner],
        resume_owners: &[ExecutionProgressOwner],
    ) -> Option<ExecutionProgress> {
        let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        state.take_for(owners, resume_owners)
    }

    pub fn next_for(&self, owners: &[ExecutionProgressOwner]) -> Option<ExecutionProgress> {
        self.next_with_frontier(owners, owners)
    }

    /// Wait for source-service progress or a reply within the supplied frontier.
    /// Callers must not block here while they own an eligible queued guest job.
    pub fn next_with_frontier(
        &self,
        owners: &[ExecutionProgressOwner],
        resume_owners: &[ExecutionProgressOwner],
    ) -> Option<ExecutionProgress> {
        preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(progress) = state.take_for(owners, resume_owners) {
                    return Some(progress);
                }
                if !state.open
                    || owners.iter().all(|owner| {
                        !state.routes.contains_key(owner) || state.cancelled.contains(owner)
                    })
                {
                    return None;
                }
                state = self
                    .router
                    .ready
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        })
    }

    #[cfg(test)]
    pub(crate) fn after_next_guest_park(&self, observe: impl FnOnce() + Send + 'static) {
        self.router.state.lock().unwrap().after_park = Some(Box::new(observe));
    }

    #[cfg(test)]
    pub(crate) fn source_inboxes_are_locked(&self) -> bool {
        matches!(
            self.router.state.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        )
    }

    #[cfg(test)]
    pub(crate) fn try_next(&self) -> Option<ExecutionProgress> {
        let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        let owner = state.queues.keys().next().copied()?;
        state.take_for(&[owner], &[owner])
    }

    #[cfg(test)]
    pub(crate) fn next(&self) -> Option<ExecutionProgress> {
        preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(owner) = state.queues.keys().next().copied() {
                    return state.take_for(&[owner], &[owner]);
                }
                if !state.open {
                    return None;
                }
                state = self
                    .router
                    .ready
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        })
    }

    /// Return a temporarily unserviceable demand to this inbox without
    /// changing its producer, request or reply receiver.
    pub fn requeue_compiler_service(
        &self,
        demand: Box<CompilerServiceDemand>,
    ) -> Result<(), Box<CompilerServiceDemand>> {
        match self
            .router
            .publish_progress(ExecutionProgress::Compiler(demand))
        {
            Ok(()) => Ok(()),
            Err(ExecutionProgress::Compiler(demand)) => Err(demand),
            Err(
                ExecutionProgress::Query(_)
                | ExecutionProgress::CompilationService(_)
                | ExecutionProgress::NativeReady(_)
                | ExecutionProgress::Reply(_),
            ) => {
                unreachable!("requeue publishes one Compiler service demand")
            },
        }
    }

    /// Close admission and wake unserved waiters. Returned original inputs keep
    /// their custody until the caller observes native callback quiescence.
    pub fn close(&self) -> Vec<PendingCompilerService> {
        let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        state.open = false;
        let queues = std::mem::take(&mut state.queues);
        let callbacks = std::mem::take(&mut state.pending_callback_services);
        let mut retained = std::mem::take(&mut state.retained);
        self.router.ready.notify_all();
        drop(state);
        drop(callbacks);
        retained.extend(queues.into_values().flatten().filter_map(cancel_progress));
        retained
    }

    /// Reject later requests from this activation and wake its queued service
    /// receivers before native retirement waits for their thread.
    pub fn cancel_activation(&self, owner: ExecutionProgressOwner) -> Vec<PendingCompilerService> {
        let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
            .unwrap_or_else(PoisonError::into_inner);
        state.cancelled.insert(owner);
        let queued = state.queues.remove(&owner).unwrap_or_default();
        self.router.ready.notify_all();
        drop(state);
        queued.into_iter().filter_map(cancel_progress).collect()
    }
}

impl Drop for CompilerServices {
    fn drop(&mut self) {
        drop(self.close());
    }
}

fn cancel_progress(progress: ExecutionProgress) -> Option<PendingCompilerService> {
    match progress {
        ExecutionProgress::Compiler(demand) => {
            Some(PendingCompilerService::Workspace(Box::new(demand.cancel())))
        },
        ExecutionProgress::Query(demand) => {
            Some(PendingCompilerService::Query(Box::new(demand.close())))
        },
        ExecutionProgress::NativeReady(_) => None,
        ExecutionProgress::CompilationService(_) => None,
        ExecutionProgress::Reply(reply) => Some(reply.close()),
    }
}

/// A live execution's admission to the compilation progress router.
pub struct ExecutionProgressRoute {
    router: Arc<CompilerServiceRouter>,
    owner: ExecutionProgressOwner,
}

impl ExecutionProgressRoute {
    /// Segment release can make another owner's retained reply eligible even
    /// when this route is cancelled and its NativeReady event is discarded.
    pub(crate) fn guest_segment_released(&self) {
        preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
                .unwrap_or_else(PoisonError::into_inner);
            state.note_guest_segment_release();
            self.router.ready.notify_all();
        });
    }
}

impl std::fmt::Debug for ExecutionProgressRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("ExecutionProgressRoute")
            .field(&self.owner)
            .finish()
    }
}

impl Drop for ExecutionProgressRoute {
    fn drop(&mut self) {
        preserving_native_errno(|| {
            let mut state = jai_ffi::lock_preserving_errno(&self.router.state)
                .unwrap_or_else(PoisonError::into_inner);
            let Some(count) = state.routes.get_mut(&self.owner) else {
                return;
            };
            *count -= 1;
            if *count == 0 {
                state.routes.remove(&self.owner);
                state.retired.insert(self.owner);
                if let Some(queue) = state.queues.remove(&self.owner) {
                    state
                        .retained
                        .extend(queue.into_iter().filter_map(cancel_progress));
                }
                self.router.ready.notify_all();
            }
        });
    }
}

struct CompilerServiceAdmission {
    open: bool,
    queues: BTreeMap<ExecutionProgressOwner, VecDeque<ExecutionProgress>>,
    cancelled: BTreeSet<ExecutionProgressOwner>,
    retired: BTreeSet<ExecutionProgressOwner>,
    routes: BTreeMap<ExecutionProgressOwner, usize>,
    callback_services: BTreeMap<
        ExecutionProgressOwner,
        std::sync::Weak<crate::machine::CompilationServiceActivation>,
    >,
    pending_callback_services: VecDeque<Arc<crate::machine::CompilationServiceActivation>>,
    servicing: BTreeMap<ExecutionProgressOwner, usize>,
    source_epoch: u64,
    retained: Vec<PendingCompilerService>,
    #[cfg(test)]
    after_park: Option<Box<dyn FnOnce() + Send>>,
}

impl Default for CompilerServiceAdmission {
    fn default() -> Self {
        Self {
            open: true,
            queues: BTreeMap::new(),
            cancelled: BTreeSet::new(),
            retired: BTreeSet::new(),
            routes: BTreeMap::new(),
            callback_services: BTreeMap::new(),
            pending_callback_services: VecDeque::new(),
            servicing: BTreeMap::new(),
            source_epoch: 0,
            retained: Vec::new(),
            #[cfg(test)]
            after_park: None,
        }
    }
}

impl CompilerServiceAdmission {
    fn note_guest_segment_release(&mut self) {
        let sources = self
            .queues
            .values()
            .filter_map(|queue| {
                let ExecutionProgress::Reply(reply) = queue.front()? else {
                    return None;
                };
                reply.eligible().then(|| reply.callback_source()).flatten()
            })
            .collect::<Vec<_>>();
        for source in sources {
            if !self
                .pending_callback_services
                .iter()
                .any(|entry| Arc::ptr_eq(entry, &source))
            {
                self.pending_callback_services.push_back(source);
            }
        }
    }

    fn live_callback_parents(&self) -> BTreeSet<ExecutionProgressOwner> {
        let mut parents = BTreeSet::new();
        for child in self
            .callback_services
            .values()
            .filter_map(std::sync::Weak::upgrade)
        {
            if !child.guest_returned() {
                parents.extend(child.suspended_ancestor_owners());
            }
        }
        parents
    }

    fn has_untried_callback(
        &self,
        attempted: &BTreeSet<(ExecutionProgressOwner, bool)>,
        blocked_parents: &BTreeSet<ExecutionProgressOwner>,
    ) -> bool {
        self.pending_callback_services.iter().any(|entry| {
            !attempted.contains(&(entry.owner(), entry.guest_returned()))
                && !self.servicing.contains_key(&entry.owner())
                && !blocked_parents.contains(&entry.owner())
        })
    }

    fn selectable_route(
        &self,
        owner: &ExecutionProgressOwner,
        parents: &BTreeSet<ExecutionProgressOwner>,
    ) -> bool {
        self.routes.contains_key(owner)
            && !self.cancelled.contains(owner)
            && !self.servicing.contains_key(owner)
            && !parents.contains(owner)
    }

    fn can_publish(
        &self,
        owner: &ExecutionProgressOwner,
        parents: &BTreeSet<ExecutionProgressOwner>,
    ) -> bool {
        self.selectable_route(owner, parents)
            && self.queues.get(owner).is_none_or(VecDeque::is_empty)
    }

    fn source_head_eligible(
        &self,
        owner: &ExecutionProgressOwner,
        frontier: &SourceProgressFrontier<'_>,
        parents: &BTreeSet<ExecutionProgressOwner>,
    ) -> bool {
        self.selectable_route(owner, parents)
            && self
                .queues
                .get(owner)
                .and_then(VecDeque::front)
                .is_some_and(|head| match head {
                    ExecutionProgress::Compiler(demand) => {
                        (demand.source_attachment_parked.is_none()
                            && !matches!(
                                demand.input.message_observation,
                                Some(jai_engine::CompilerMessageObservation::Pending(_))
                            ))
                            || frontier.retry_parked.contains(owner)
                    },
                    ExecutionProgress::Reply(reply) => {
                        frontier.resumes.contains(owner) && reply.eligible()
                    },
                    _ => true,
                })
    }

    fn take_source_for(
        &mut self,
        frontier: &SourceProgressFrontier<'_>,
    ) -> Option<ExecutionProgress> {
        let parents = self.live_callback_parents();
        if let Some(index) = self.pending_callback_services.iter().position(|entry| {
            let owner = entry.owner();
            !self.servicing.contains_key(&owner)
                && !parents.contains(&owner)
                && frontier
                    .callbacks
                    .is_none_or(|owners| owners.contains(&owner))
        }) {
            return self
                .pending_callback_services
                .remove(index)
                .map(ExecutionProgress::CompilationService);
        }
        let owner = frontier
            .owners
            .iter()
            .find(|owner| self.source_head_eligible(owner, frontier, &parents))?;
        self.take_head(owner)
    }

    fn take_head(&mut self, owner: &ExecutionProgressOwner) -> Option<ExecutionProgress> {
        let queue = self.queues.get_mut(owner).expect("eligible source queue");
        let progress = queue.pop_front();
        if queue.is_empty() {
            self.queues.remove(owner);
        }
        progress
    }

    fn take_for(
        &mut self,
        owners: &[ExecutionProgressOwner],
        resume_owners: &[ExecutionProgressOwner],
    ) -> Option<ExecutionProgress> {
        self.take_source_for(&SourceProgressFrontier {
            owners,
            resumes: resume_owners,
            retry_parked: owners,
            callbacks: None,
        })
    }
}

#[derive(Default)]
struct CompilerServiceRouter {
    private_without_pump: bool,
    state: Mutex<CompilerServiceAdmission>,
    ready: Condvar,
}

enum PublicationKind {
    Existing,
    InitialWait,
}

pub(crate) type ProgressPublication =
    Result<Option<GuestWaitGuard>, jai_engine::Refused<ExecutionProgress, Fault>>;

/// Thread-safe admission to a router without exposing its queued world graph.
///
/// The concrete router must satisfy these transfer bounds. Publishers carry
/// that checked contract without exposing the recursive queued-world types.
trait ExecutionProgressIngress: Send + Sync {
    /// Admit the original progress or return it unchanged on refusal.
    /// A new synchronous service parks its guest in the same router transaction.
    fn admit_progress(
        &self,
        progress: ExecutionProgress,
        kind: PublicationKind,
    ) -> ProgressPublication;

    fn publish_progress(&self, progress: ExecutionProgress) -> Result<(), ExecutionProgress> {
        self.admit_progress(progress, PublicationKind::Existing)
            .map(drop)
            .map_err(|refused| *refused.input)
    }

    /// Observe admission for diagnostics, without granting a publication lease.
    fn is_open(&self) -> bool;
    fn source_epoch(&self) -> u64;
    fn track_compiler_callout(&self, owners: &[ExecutionProgressOwner], enter: bool);
    fn retain_completed_reply(&self, reply: PendingCompilerService);
    fn notify_callback_source_world(&self, world: &Arc<crate::machine::MachineWorld>);
    fn requeue_callback_service(
        &self,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) -> Result<(), Fault>;
    fn register_callback_service(
        self: Arc<Self>,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) -> Result<Option<ExecutionProgressRoute>, Fault>;
    fn retire_callback_service(&self, entry: &Arc<crate::machine::CompilationServiceActivation>);
}

impl CompilerServiceRouter {
    fn note_source_progress(&self) {
        preserving_native_errno(|| {
            let mut state =
                jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
            state.source_epoch = state.source_epoch.wrapping_add(1);
        });
    }
}

impl ExecutionProgressIngress for CompilerServiceRouter {
    fn notify_callback_source_world(&self, world: &Arc<crate::machine::MachineWorld>) {
        let mut state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        if !state.open {
            return;
        }
        let entries = state
            .callback_services
            .values()
            .filter_map(std::sync::Weak::upgrade)
            .filter(|entry| entry.uses_world(world))
            .collect::<Vec<_>>();
        for entry in entries {
            if !state
                .pending_callback_services
                .iter()
                .any(|original| Arc::ptr_eq(original, &entry))
            {
                state.pending_callback_services.push_back(entry);
            }
        }
        self.ready.notify_all();
    }

    fn requeue_callback_service(
        &self,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) -> Result<(), Fault> {
        let mut state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        if !state.open {
            return Err(Fault::new("the compilation closed callback source routing"));
        }
        if !state
            .pending_callback_services
            .iter()
            .any(|pending| Arc::ptr_eq(pending, entry))
        {
            state.pending_callback_services.push_back(Arc::clone(entry));
        }
        self.ready.notify_all();
        Ok(())
    }

    fn register_callback_service(
        self: Arc<Self>,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) -> Result<Option<ExecutionProgressRoute>, Fault> {
        let owner = entry.owner();
        let mut state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        if !state.open
            || state.cancelled.contains(&owner)
            || state.retired.contains(&owner)
            || state.routes.contains_key(&owner)
        {
            return Err(Fault::new(
                "the callback service entry is not available for admission",
            ));
        }
        // Preserve the same admission gate, but don't retain a lifecycle
        // notification or tombstone that no source driver can ever consume.
        if self.private_without_pump && entry.product().compiler_service_owner().is_none() {
            return Ok(None);
        }
        state.callback_services.insert(owner, Arc::downgrade(entry));
        state.pending_callback_services.push_back(Arc::clone(entry));
        state.routes.insert(owner, 1);
        self.ready.notify_all();
        drop(state);
        Ok(Some(ExecutionProgressRoute {
            router: self,
            owner,
        }))
    }

    fn retire_callback_service(&self, entry: &Arc<crate::machine::CompilationServiceActivation>) {
        let mut state =
            jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
        if state
            .callback_services
            .get(&entry.owner())
            .is_some_and(|original| original.ptr_eq(&Arc::downgrade(entry)))
        {
            state.callback_services.remove(&entry.owner());
            state.source_epoch = state.source_epoch.wrapping_add(1);
            if state.open {
                state.pending_callback_services.push_back(Arc::clone(entry));
            }
        }
        self.ready.notify_all();
    }

    fn retain_completed_reply(&self, reply: PendingCompilerService) {
        jai_ffi::lock_preserving_errno(&self.state)
            .unwrap_or_else(PoisonError::into_inner)
            .retained
            .push(reply);
    }

    fn admit_progress(
        &self,
        mut progress: ExecutionProgress,
        kind: PublicationKind,
    ) -> ProgressPublication {
        preserving_native_errno(move || {
            let source_world = match &progress {
                ExecutionProgress::Query(demand) => Some(Arc::clone(demand.input().source_world())),
                ExecutionProgress::Compiler(demand) => demand
                    .input
                    .request
                    .entered
                    .as_ref()
                    .map(|entry| Arc::clone(entry.source_world())),
                ExecutionProgress::Reply(reply) => match &reply.payload {
                    ReadyReplyPayload::Query(ready) => {
                        Some(Arc::clone(ready.demand.input().source_world()))
                    },
                    ReadyReplyPayload::Workspace(ready) => ready
                        .demand
                        .input
                        .request
                        .entered
                        .as_ref()
                        .map(|entry| Arc::clone(entry.source_world())),
                },
                ExecutionProgress::CompilationService(_) | ExecutionProgress::NativeReady(_) => {
                    None
                },
            };
            let callback_source = match &progress {
                ExecutionProgress::Query(demand) => demand.input().callback_source(),
                ExecutionProgress::Compiler(demand) => demand
                    .input
                    .request
                    .entered
                    .as_ref()
                    .and_then(crate::machine::native_activation::EnteredExecution::service_ancestor)
                    .map(Arc::clone),
                ExecutionProgress::Reply(reply) => match &reply.payload {
                    ReadyReplyPayload::Query(ready) => ready.demand.input().callback_source(),
                    ReadyReplyPayload::Workspace(ready) => ready
                        .demand
                        .input
                        .request
                        .entered
                        .as_ref()
                        .and_then(
                            crate::machine::native_activation::EnteredExecution::service_ancestor,
                        )
                        .map(Arc::clone),
                },
                ExecutionProgress::CompilationService(_) | ExecutionProgress::NativeReady(_) => {
                    None
                },
            };
            let owner = match &progress {
                ExecutionProgress::Compiler(demand) => demand.input.progress_owner(),
                ExecutionProgress::Query(demand) => demand.input().progress_owner(),
                ExecutionProgress::NativeReady(owner) => Ok(*owner),
                ExecutionProgress::CompilationService(entry) => Ok(entry.owner()),
                ExecutionProgress::Reply(reply) => reply.owner(),
            };
            let owner = match owner {
                Ok(owner) => owner,
                Err(fault) => return Err(jai_engine::Refused::new(progress, fault)),
            };
            let mut state =
                jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
            if !state.open {
                let fault = progress.publication_fault(false);
                return Err(jai_engine::Refused::new(progress, fault));
            }
            if state.cancelled.contains(&owner) {
                drop(state);
                if let Some(retained) = cancel_progress(progress) {
                    // Cancellation closes the receiver, not the lifetime of
                    // already performed results or their native backing.
                    self.retain_completed_reply(retained);
                }
                return Ok(None);
            }
            if !state.routes.contains_key(&owner) {
                let fault = progress.publication_fault(true);
                return Err(jai_engine::Refused::new(progress, fault));
            }
            // Physically release the segment before a reply can claim it. The
            // source pump can observe Parked immediately, but it cannot inspect
            // the inbox until this same lock publishes the demand.
            let guest = if matches!(kind, PublicationKind::InitialWait) {
                match progress.park_for_service() {
                    Ok(guest) => guest,
                    Err(fault) => return Err(jai_engine::Refused::new(progress, fault)),
                }
            } else {
                None
            };
            if guest.is_some() {
                state.note_guest_segment_release();
            }
            #[cfg(test)]
            if guest.is_some()
                && let Some(observe) = state.after_park.take()
            {
                observe();
            }
            if matches!(&progress, ExecutionProgress::NativeReady(_)) {
                state.source_epoch = state.source_epoch.wrapping_add(1);
            }
            state.queues.entry(owner).or_default().push_back(progress);
            if let Some(world) = source_world {
                let entries = state
                    .callback_services
                    .values()
                    .filter_map(std::sync::Weak::upgrade)
                    .filter(|entry| entry.uses_world(&world))
                    .collect::<Vec<_>>();
                for entry in entries {
                    if !state
                        .pending_callback_services
                        .iter()
                        .any(|original| Arc::ptr_eq(original, &entry))
                    {
                        state.pending_callback_services.push_back(entry);
                    }
                }
            }
            if let Some(entry) = callback_source
                && !state
                    .pending_callback_services
                    .iter()
                    .any(|original| Arc::ptr_eq(original, &entry))
            {
                state.pending_callback_services.push_back(entry);
            }
            self.ready.notify_all();
            Ok(guest.as_ref().map(GuestWaitGuard::new))
        })
    }

    fn source_epoch(&self) -> u64 {
        preserving_native_errno(|| {
            jai_ffi::lock_preserving_errno(&self.state)
                .unwrap_or_else(PoisonError::into_inner)
                .source_epoch
        })
    }

    fn track_compiler_callout(&self, owners: &[ExecutionProgressOwner], enter: bool) {
        preserving_native_errno(|| {
            let mut state =
                jai_ffi::lock_preserving_errno(&self.state).unwrap_or_else(PoisonError::into_inner);
            for owner in owners {
                if enter {
                    *state.servicing.entry(*owner).or_default() += 1;
                } else {
                    let count = state
                        .servicing
                        .get_mut(owner)
                        .expect("active Compiler callout");
                    *count -= 1;
                    if *count == 0 {
                        state.servicing.remove(owner);
                    }
                }
            }
            if !enter {
                self.ready.notify_all();
            }
        });
    }

    fn is_open(&self) -> bool {
        jai_ffi::lock_preserving_errno(&self.state)
            .unwrap_or_else(PoisonError::into_inner)
            .open
    }
}

/// Transferable publication capability for one compilation's original router.
#[derive(Clone)]
pub struct CompilerServicePublisher {
    ingress: Arc<dyn ExecutionProgressIngress>,
}

impl CompilerServicePublisher {
    pub(crate) fn notify_callback_source_world(&self, world: &Arc<crate::machine::MachineWorld>) {
        self.ingress.notify_callback_source_world(world);
    }

    pub(crate) fn requeue_callback_service(
        &self,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) -> Result<(), Fault> {
        self.ingress.requeue_callback_service(entry)
    }

    /// Enroll the actual callback entry and route before guest effects or queries.
    pub(crate) fn register_callback_service(
        &self,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) -> Result<Option<ExecutionProgressRoute>, Fault> {
        Arc::clone(&self.ingress).register_callback_service(entry)
    }

    pub(crate) fn retire_callback_service(
        &self,
        entry: &Arc<crate::machine::CompilationServiceActivation>,
    ) {
        self.ingress.retire_callback_service(entry);
    }

    pub(crate) fn publish_progress(
        &self,
        progress: ExecutionProgress,
    ) -> Result<(), ExecutionProgress> {
        self.ingress.publish_progress(progress)
    }

    pub(crate) fn publish_waiting(&self, demand: ExecutionProgress) -> ProgressPublication {
        self.ingress
            .admit_progress(demand, PublicationKind::InitialWait)
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.ingress, &other.ingress)
    }

    pub(crate) fn is_open(&self) -> bool {
        self.ingress.is_open()
    }

    #[expect(
        clippy::let_underscore_must_use,
        reason = "a closed or unregistered route has no native readiness listener"
    )]
    pub(crate) fn notify_native(&self, owner: ExecutionProgressOwner) {
        let _ = self.publish_progress(ExecutionProgress::NativeReady(owner));
    }

    pub fn publish(
        &self,
        input: CompilerServiceInput,
    ) -> Result<CompilerServiceWait, jai_engine::Refused<CompilerServiceInput, Fault>> {
        preserving_native_errno(move || {
            if input.request.identity.executable != input.product.incarnation()
                || input.request.identity.source_owner
                    != crate::machine::Program::source_owner(&*input.product)
            {
                let fault = input.fault("Compiler service demand belongs to another executable");
                return Err(jai_engine::Refused::new(input, fault));
            }
            let (completed, reply) = mpsc::channel();
            let request = input.request.clone();
            let demand = Box::new(CompilerServiceDemand {
                input,
                completed,
                handler_performed: false,
                source_attachment_parked: None,
                guest: None,
                publisher: self.clone(),
            });
            match self.publish_waiting(ExecutionProgress::Compiler(demand)) {
                Ok(guest_wait) => Ok(CompilerServiceWait {
                    request,
                    reply,
                    _guest: guest_wait,
                }),
                Err(refused) => {
                    let ExecutionProgress::Compiler(demand) = *refused.input else {
                        unreachable!("publication preserves the original service demand")
                    };
                    Err(jai_engine::Refused::new(demand.input, *refused.reason))
                },
            }
        })
    }
}

/// An owned request, not a borrowed executor or semantic workspace.
pub struct CompilerServiceDemand {
    input: CompilerServiceInput,
    completed: mpsc::Sender<Result<WorkspaceReply, Fault>>,
    handler_performed: bool,
    source_attachment_parked: Option<u64>,
    guest: Option<Arc<crate::machine::native_activation::GuestWaitTicket>>,
    publisher: CompilerServicePublisher,
}

impl CompilerServiceDemand {
    /// A popped demand still owns its synchronously parked route and stack.
    /// Nested source schedulers must not wait on this route or its ancestors.
    pub fn hold_callout(&self) -> Result<impl Drop + use<>, Fault> {
        struct Callout {
            publisher: CompilerServicePublisher,
            owners: Vec<ExecutionProgressOwner>,
        }
        impl Drop for Callout {
            fn drop(&mut self) {
                self.publisher
                    .ingress
                    .track_compiler_callout(&self.owners, false);
            }
        }
        let mut owners = vec![self.input.progress_owner()?];
        if let Some(entry) = self
            .input
            .request
            .entered
            .as_ref()
            .and_then(crate::machine::native_activation::EnteredExecution::service_ancestor)
        {
            owners.push(entry.owner());
            owners.extend(entry.suspended_ancestor_owners());
            owners.sort_unstable();
            owners.dedup();
        }
        self.publisher.ingress.track_compiler_callout(&owners, true);
        Ok(Callout {
            publisher: self.publisher.clone(),
            owners,
        })
    }

    /// The exact FILE receiver remains queued, but cannot itself wake a
    /// scheduler that has already tried its source acquisition.
    pub fn mark_source_attachment_parked(&mut self) {
        self.source_attachment_parked = Some(self.publisher.ingress.source_epoch());
    }

    /// Whether the outer handler has already performed work for this request,
    /// including before a yield that returned it to the original inbox.
    pub fn handler_performed(&self) -> bool {
        self.handler_performed
    }

    pub fn mark_handler_performed(&mut self) {
        self.handler_performed = true;
    }

    #[expect(
        clippy::let_underscore_must_use,
        reason = "a disconnected waiter is gone and the original request is returned to its owner"
    )]
    fn cancel(self) -> CompilerServiceInput {
        let mut fault = self.input.fault("Compiler service request was cancelled");
        fault.kind = crate::machine::FaultKind::CompilerServiceCancelled;
        let _ = self.completed.send(Err(fault));
        self.input
    }

    pub fn input(&self) -> &CompilerServiceInput {
        &self.input
    }

    pub fn set_message_observation(
        &mut self,
        observation: jai_engine::CompilerMessageObservation,
    ) -> Result<(), Fault> {
        if !matches!(
            &self.input.request.operation,
            crate::machine::WorkspaceOperation::WaitForMessage
        ) {
            return Err(Fault::new(
                "a compiler-message observation belongs only to a message-wait demand",
            )
            .at_source(self.input.request.identity.source_span));
        }
        if let Some(previous) = self.input.message_observation.as_ref() {
            let previous_intercept = message_observation_intercept(previous);
            let next_intercept = message_observation_intercept(&observation);
            if previous_intercept.is_some()
                && next_intercept.is_some()
                && previous_intercept != next_intercept
            {
                return Err(Fault::new(
                    "a refreshed compiler-message observation changed its intercept",
                )
                .at_source(self.input.request.identity.source_span));
            }
        }
        self.input.message_observation = Some(observation);
        Ok(())
    }

    pub fn serve(
        self,
        serve: impl FnOnce(&CompilerServiceInput) -> Result<WorkspaceReply, Fault>,
    ) -> Result<(), Box<UndeliveredCompilerService>> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| serve(&self.input))) {
            Ok(reply) => self.complete(reply),
            Err(payload) => {
                let mut fault = self
                    .input
                    .fault("Compiler service owner unwound; its outcome is unknown");
                fault.kind = crate::machine::FaultKind::CompilerServiceUnwound;
                self.resume_unwind(fault, payload)
            },
        }
    }

    /// Transfer the terminal fault before resuming the original panic payload.
    ///
    /// An entered native waiter still needs coordinator admission to resume; no
    /// reply-slot lock is acquired or existing completion replaced. If the
    /// receiver was dropped, no callback remains blocked on this demand. Release
    /// its returned input and result rather than replacing the original panic
    /// with a delivery error. Live native callers cannot abandon `wait`: they
    /// synchronously own its receiver until it returns.
    pub fn resume_unwind(self, fault: Fault, payload: Box<dyn std::any::Any + Send>) -> ! {
        match self.complete(Err(fault)) {
            Ok(()) => {},
            Err(undelivered) => drop(undelivered),
        }
        std::panic::resume_unwind(payload)
    }

    /// Transfer the completed result to its existing receiver or, for an entered
    /// native command, to compilation-owned resume admission. A refused handoff
    /// returns both the exact request and performed result.
    pub fn complete(
        self,
        reply: Result<WorkspaceReply, Fault>,
    ) -> Result<(), Box<UndeliveredCompilerService>> {
        if self.guest.is_some() {
            let publisher = self.publisher.clone();
            return match publisher.publish_progress(ExecutionProgress::Reply(ReadyExecutionReply {
                payload: ReadyReplyPayload::Workspace(Box::new(ReadyReply {
                    demand: self,
                    reply,
                })),
            })) {
                Ok(()) => Ok(()),
                Err(ExecutionProgress::Reply(ready)) => {
                    let PendingCompilerService::WorkspaceReply(undelivered) = ready.close() else {
                        unreachable!()
                    };
                    Err(undelivered)
                },
                Err(_) => unreachable!("reply publication preserves its payload"),
            };
        }
        self.complete_direct(reply)
    }

    fn complete_direct(
        self,
        reply: Result<WorkspaceReply, Fault>,
    ) -> Result<(), Box<UndeliveredCompilerService>> {
        self.completed
            .send(reply)
            .map_err(|mpsc::SendError(reply)| {
                Box::new(UndeliveredCompilerService {
                    input: self.input,
                    reply,
                })
            })
    }
}

fn message_observation_intercept(
    observation: &jai_engine::CompilerMessageObservation,
) -> Option<jai_engine::InterceptHandle> {
    match observation {
        jai_engine::CompilerMessageObservation::Pending(wait) => Some(wait.intercept()),
        jai_engine::CompilerMessageObservation::Selected { commit, .. } => Some(commit.intercept()),
        jai_engine::CompilerMessageObservation::Closed(_) => None,
    }
}

#[derive(Debug)]
pub struct UndeliveredCompilerService {
    pub input: CompilerServiceInput,
    pub reply: Result<WorkspaceReply, Fault>,
}

/// Held by the original native activation with its stack and backing claims.
/// An entered wait is consumed synchronously on that same native stack.
pub struct CompilerServiceWait {
    // Recover execution before releasing any request/receiver backing.
    _guest: Option<crate::machine::native_activation::GuestWaitGuard>,
    request: WorkspaceRequest,
    reply: mpsc::Receiver<Result<WorkspaceReply, Fault>>,
}

impl CompilerServiceWait {
    pub fn request(&self) -> &WorkspaceRequest {
        &self.request
    }

    pub fn wait(self) -> Result<WorkspaceReply, Fault> {
        preserving_native_errno(move || {
            self.reply.recv().unwrap_or_else(|_| {
                let message = if matches!(
                    self.request
                        .reply_slot
                        .try_read()
                        .map(|reply| reply.clone()),
                    Ok(Some(crate::HostCompletion::Unwound))
                ) {
                    "the Compiler service owner stopped after admission; its outcome is unknown"
                } else {
                    "the Compiler service owner stopped before returning the pending reply"
                };
                Err(Fault::new(message).at_source(self.request.identity.source_span))
            })
        })
    }
}

const _: fn() = || {
    fn transferable<T: Send>() {}
    fn shared<T: Send + Sync>() {}
    transferable::<CompilerServiceDemand>();
    transferable::<CompilerServiceWait>();
    shared::<CompilerServicePublisher>();
    transferable::<ExecutionProgress>();
};
