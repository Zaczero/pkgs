//! The scheduler owns obligations, parked drafts and wakeups. A facet's slot
//! publishes a terminal answer once; queue and wait state belong only to the coordinator.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, VecDeque};
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, mpsc};
use std::time::Instant;

use hashbrown::HashMap;
use jai_base::{FileId, TextRange};
use jai_check::{
    BodyDraft, DiagId, EvalId, EvalKey, FacetKey, MutatorId, PendingBypass, StmtRef, WaitTarget,
};
use jai_core::{
    ChunkedOnceTable, Diag, DiagNote, DiagSeverity, DiagSink, IndexVec, Phase, PhaseSpan,
    WorkerTelemetry, define_index,
};
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;

use crate::ctfe::RunWait;
use crate::wait_graph;

pub(crate) type Map<K, V> = HashMap<K, V, FxBuildHasher>;

define_index!(pub(crate) struct SlotId, unordered);

/// Canonical effect priority assigned by the coordinator, never by workers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct CausalPriorityKey {
    pub causal_birth: u64,
    pub file_admission: u32,
    pub byte_offset: u32,
    pub facet_rank: u8,
    pub body_rev: u16,
    pub inst_rank: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    Pure,
    Coordinator,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Task {
    pub key: FacetKey,
    pub priority: CausalPriorityKey,
    pub file: FileId,
    pub span: TextRange,
    pub lane: Lane,
}

pub(crate) enum FacetSlot<V> {
    Ready(V),
    /// A prerequisite of an immutable inference probe, not executable output.
    InferenceInput(jai_check::ScopeId, jai_core::SymId),
    Failed(DiagId),
}

/// Task registration changes only between waves. Readers look up published
/// answers without the scheduler lock, even during concurrent publication.
pub(crate) struct FacetTable<V> {
    ids: Map<FacetKey, SlotId>,
    tasks: IndexVec<SlotId, Task>,
    slots: ChunkedOnceTable<FacetSlot<V>>,
}

impl<V> Default for FacetTable<V> {
    fn default() -> Self {
        Self {
            ids: Map::default(),
            tasks: IndexVec::new(),
            slots: ChunkedOnceTable::new(),
        }
    }
}

impl<V> FacetTable<V> {
    pub fn register(&mut self, task: Task) {
        match self.ids.entry(task.key) {
            hashbrown::hash_map::Entry::Vacant(slot) => {
                slot.insert(self.tasks.push(task));
            },
            hashbrown::hash_map::Entry::Occupied(_) => {
                panic!("duplicate facet producer: {:?}", task.key)
            },
        }
    }

    pub fn get(&self, key: FacetKey) -> Option<&FacetSlot<V>> {
        self.id(key).and_then(|id| self.slot(id))
    }
    pub(crate) fn published(&self) -> impl Iterator<Item = &V> {
        self.tasks
            .iter_enumerated()
            .filter_map(|(id, _)| match self.slot(id) {
                Some(FacetSlot::Ready(value)) => Some(value),
                _ => None,
            })
    }
    pub fn is_registered(&self, key: FacetKey) -> bool {
        self.ids.contains_key(&key)
    }
    fn id(&self, key: FacetKey) -> Option<SlotId> {
        self.ids.get(&key).copied()
    }
    fn slot(&self, id: SlotId) -> Option<&FacetSlot<V>> {
        self.slots.get(id.to_u32())
    }
    pub(crate) fn task(&self, id: SlotId) -> Task {
        self.tasks[id]
    }
    fn publish(&self, id: SlotId, value: FacetSlot<V>) {
        assert!(
            self.slots.insert(id.to_u32(), value).is_ok(),
            "facet completed twice: {:?}",
            self.task(id).key
        );
    }
}

pub(crate) enum Outcome<V> {
    Ready(V),
    /// A prerequisite of an immutable inference probe, not executable output.
    InferenceInput(jai_check::ScopeId, jai_core::SymId),
    Failed(DiagId),
    Error(Box<[Diag]>),
    Blocked(WaitTarget, TextRange),
    VmWait(RunWait),
    ImportWait(MutatorId),
    /// The invocation ended without publishing a value for this facet.
    Exited(i32),
    Interrupted,
}

impl<V> Outcome<V> {
    pub(crate) fn error(diag: Diag) -> Self {
        Self::Error(Box::new([diag]))
    }
}

/// Only serial effects and publication can open barriers. Pure workers
/// neither allocate this buffer nor carry it through the result queue.
pub(crate) type Opened = SmallVec<[WaitTarget; 2]>;

pub(crate) struct Work<V> {
    pub outcome: Outcome<V>,
    pub draft: Option<Box<BodyDraft>>,
    pub bypasses: Vec<PendingBypass>,
    /// Independently runnable jobs discovered by this check or effect.
    pub demands: Vec<FacetKey>,
}

impl<V> From<Outcome<V>> for Work<V> {
    fn from(outcome: Outcome<V>) -> Self {
        Self {
            outcome,
            draft: None,
            bypasses: Vec::new(),
            demands: Vec::new(),
        }
    }
}

/// Only a name wait can be invalidated by a different selector publishing.
/// A resumed body may already be parked on its next, unrelated operation.
pub(crate) enum Recheck {
    Partial(FacetKey),
    Selection(FacetKey, TextRange),
}

/// Increasing permissions on a cyclic wildcard edge. An independent
/// producer can still break the cycle while its readers try other writers.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SelectorRead {
    Sibling,
    Fallback,
    Own,
}

pub(crate) trait Executor: Send + Sync {
    type Value: Send + Sync + 'static;
    type Coordinator;
    fn facets(&self) -> &FacetTable<Self::Value>;
    fn facet_label(&self, key: FacetKey) -> String {
        format!("{key:?}")
    }
    fn pure(&self, task: Task, draft: Option<Box<BodyDraft>>) -> Work<Self::Value>;
    fn coordinator(
        &mut self,
        coordinator: &mut Self::Coordinator,
        task: Task,
        opened: &mut Opened,
    ) -> Work<Self::Value>;
    fn limit_optional_work(&mut self, _scheduled_errors: usize) {}
    fn flush_bypasses(&mut self, _bypasses: Vec<PendingBypass>) {}
    fn before_publish(
        &mut self,
        _task: Task,
        _report: &mut Work<Self::Value>,
        _opened: &mut Opened,
        _recheck: &mut Vec<Recheck>,
    ) {
    }
    /// Return true once when a new dependency may read a partial result
    /// already available to its caller. A cycle must stop on a repeat visit.
    fn forward_partial(&mut self, _caller: FacetKey, _dependency: FacetKey) -> bool {
        false
    }
    fn barrier_ready(&self, _target: WaitTarget) -> bool {
        false
    }
    /// A first demand that would otherwise commit to a program default.
    fn program_default(&self, _key: FacetKey) -> Option<Setting> {
        None
    }
    fn take_setting_changes(&mut self) -> SettingChanges {
        SettingChanges::default()
    }
    /// Append the parsed offers. Return true for a wildcard source that
    /// can itself hide another supplier behind an unsettled name lookup.
    fn possible_offers(&self, _id: MutatorId, _offers: &mut PossibleOffers) -> bool {
        false
    }
    /// A single runnable producer suffices to release this reader. Other
    /// producers remain independent obligations even after it wakes.
    fn alternative_producers(&self, _reader: FacetKey) -> &[FacetKey] {
        &[]
    }
    /// The exact pending producers of a barrier, if known. This is consulted
    /// only for reporting or recovery after a wave, not on normal reads.
    fn barrier_producers(&self, _target: WaitTarget) -> SmallVec<[FacetKey; 4]> {
        SmallVec::new()
    }
    /// Transfer a later selector or its detached #run to its aggregate's
    /// ordered frontier. The semantic wait still names the actual producer.
    fn defer_selector(&mut self, _site: StmtRef) -> bool {
        false
    }
    fn defer_selector_eval(&mut self, _eval: EvalId) -> bool {
        false
    }
    fn has_deferred_selectors(&self) -> bool {
        false
    }
    /// Choose one unstarted selector or ready evaluation. Blocked sites
    /// do not keep later prerequisites from running.
    fn take_selector_work(&mut self) -> Option<FacetKey> {
        None
    }
    /// Index owner namespaces before an immutable check batch borrows them.
    fn prepare_pure(&mut self, _task: Task, _draft: Option<&mut BodyDraft>) {}
    /// Try a visible name in a wildcard cycle, including a possible cycle
    /// through a deferred setting. Retry only when the permission increases.
    fn permit_cyclic_read(
        &mut self,
        _consumer: FacetKey,
        _target: WaitTarget,
        _span: TextRange,
        _permission: SelectorRead,
    ) -> bool {
        false
    }
    /// Retire pending effects on scheduler-issued failure, not only after an
    /// attempted effect returns. Existing reverse waiters also need a wakeup.
    fn abandon(&mut self, _task: Task) -> Opened {
        SmallVec::new()
    }
    /// `blame` is the canonical first waiter at the stall that requested
    /// sealing, even if name recovery defers it. Success wakes the bucket once.
    fn seal_barrier(&mut self, _target: WaitTarget, _blame: Task) -> bool {
        false
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Unstarted,
    Deferred,
    Queued,
    Running,
    Waiting,
    Complete,
}

#[derive(Clone, Copy, Debug)]
struct Edge {
    target: WaitTarget,
    span: TextRange,
    reverse_index: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ReadyEffect(CausalPriorityKey, SlotId);
impl Ord for ReadyEffect {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.0, self.1.to_u32()).cmp(&(other.0, other.1.to_u32()))
    }
}
impl PartialOrd for ReadyEffect {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Offering a setting is only an ordering hint, never a request, a demand on
/// a hidden branch, or an edge in the cycle detector.
pub(crate) type Setting = (FileId, jai_core::SymId);

#[derive(Default)]
pub(crate) struct PossibleOffers {
    pub settings: SmallVec<[Setting; 2]>,
    pub opaque: bool,
}

#[derive(Default)]
pub(crate) struct SettingChanges {
    pub supplied: Vec<Setting>,
    pub guarded: bool,
}

#[derive(Default)]
struct ProgramDefaults {
    pending: Map<Setting, jai_base::HashSet<SlotId>>,
    plan: Option<Box<AdmissionOrder>>,
}

/// The exact reverse waits ending at deferred defaults form disjoint trees.
/// Reuse the dependency-first order while membership and offers stay fixed,
/// up to the first ambiguous component. An actual can skip its tree's turn.
#[derive(Default)]
struct AdmissionOrder {
    owners: Map<SlotId, SlotId>,
    // Only try a provisional read when its blocking source would need
    // a default. An independent supplier can make that retry unnecessary.
    retries: Map<SlotId, Vec<SlotId>>,
    next: VecDeque<SlotId>,
    // Retain known offers across pivots, not opaque imports: another effect
    // can resolve their files or instances without touching a reverse wait.
    remaining: Option<OffersGraph>,
    // The preferred pivot is first. A supplied peer can split the cycle.
    cycle: SmallVec<[SlotId; 4]>,
}

impl AdmissionOrder {
    fn build(state: &SchedulerState, executor: &impl Executor) -> Self {
        let table = executor.facets();
        let mut order = Self::default();
        let mut inputs = Vec::new();
        let mut blocked = Vec::new();
        let mut stack = Vec::new();
        for (&setting, roots) in &state.program_defaults.pending {
            for &root in roots {
                let mut offers = PossibleOffers::default();
                stack.push((root, None));
                while let Some((node, blocker)) = stack.pop() {
                    order.owners.insert(node, root);
                    let key = table.task(node).key;
                    let mut wildcard = false;
                    if let FacetKey::ScopeMutator(id) = key {
                        let start = offers.settings.len();
                        wildcard = executor.possible_offers(id, &mut offers);
                        if let Some(reader) = blocker {
                            blocked.extend(
                                offers.settings[start..]
                                    .iter()
                                    .map(|&target| (root, reader, target)),
                            );
                        }
                    }
                    if let Some(waiters) = state.waiters.get(&WaitTarget::Facet(key)) {
                        // Carry the nearest obstructed read through ordinary
                        // dependencies, e.g. a guard's detached #run body.
                        stack.extend(waiters.iter().map(|&reader| {
                            (reader, if wildcard { Some(reader) } else { blocker })
                        }));
                    }
                }
                if offers.opaque || !offers.settings.is_empty() {
                    inputs.push((root, setting, offers));
                }
            }
        }
        // A load/insert can supply any reader. If several are pending, first
        // follow known suppliers to those admissions: an unrelated load
        // shouldn't force a fallback ahead of an already visible chain.
        let opaque = inputs.iter().any(|(_, _, offers)| offers.opaque);
        let mut offered = jai_base::HashSet::default();
        if opaque {
            for (_, input, offers) in &inputs {
                offered.extend(offers.settings.iter().copied().filter(|s| s != input));
            }
        }
        inputs.sort_unstable_by_key(|(id, setting, offers)| {
            (
                !offers.opaque,
                offers.opaque && !offered.contains(setting),
                ReadyEffect(table.task(*id).priority, *id),
            )
        });
        // Share a setting vertex across instances rather than expanding a
        // Cartesian product of readers and suppliers.
        let mut graph = vec![Vec::new(); inputs.len()];
        let mut settings = Map::default();
        for (i, &(_, setting, _)) in inputs.iter().enumerate() {
            let index = inputs.len() + settings.len();
            graph[i].push(*settings.entry(setting).or_insert(index));
        }
        graph.resize_with(inputs.len() + settings.len(), Vec::new);
        for (i, (_, _, offers)) in inputs.iter().enumerate() {
            for setting in &offers.settings {
                if let Some(&target) = settings.get(setting) {
                    graph[target].push(i);
                }
            }
        }
        if !blocked.is_empty() {
            // An unopened source might supply any setting, but that alone
            // is not a reason to bypass it. Follow the *known* prerequisites
            // of opaque admissions. Only an offer of one of those settings
            // can close a path back to a blocking wildcard. In particular,
            // a load on an independent input still gets to add overloads.
            let mut needed = vec![false; graph.len()];
            let mut work: Vec<_> = inputs
                .iter()
                .enumerate()
                .filter_map(|(i, (_, _, offers))| offers.opaque.then_some(i))
                .collect();
            while let Some(i) = work.pop() {
                if !std::mem::replace(&mut needed[i], true) {
                    work.extend_from_slice(&graph[i]);
                }
            }
            for (root, reader, target) in blocked {
                if settings.get(&target).is_some_and(|&i| needed[i]) {
                    order.retries.entry(root).or_default().push(reader);
                }
            }
        }
        let roots = inputs.into_iter().map(|(root, ..)| root).collect();
        let mut graph = OffersGraph::new(roots, graph);
        graph.prefix(&state.status, &mut order);
        if !opaque && !order.cycle.is_empty() {
            order.remaining = Some(graph);
        }
        order
    }
}

struct OffersGraph {
    roots: Vec<SlotId>,
    edges: Vec<Vec<usize>>,
    walk: wait_graph::Components,
}

impl OffersGraph {
    fn new(roots: Vec<SlotId>, edges: Vec<Vec<usize>>) -> Self {
        Self {
            roots,
            walk: wait_graph::Components::new(edges.len()),
            edges,
        }
    }

    fn prefix(&mut self, status: &[Status], order: &mut AdmissionOrder) {
        let roots = &self.roots;
        let live = |node: usize| {
            roots
                .get(node)
                .is_none_or(|id| status[id.index()] == Status::Deferred)
        };
        self.walk.prefix(&self.edges, live, |component| {
            let mut members = component.iter().copied().filter(|&i| i < roots.len());
            let Some(first) = members.next() else {
                return true;
            };
            if let Some(other) = members.clone().min() {
                let pivot = first.min(other);
                order.cycle.push(roots[pivot]);
                order.cycle.extend(
                    component
                        .iter()
                        .copied()
                        .filter(|&i| i < roots.len() && i != pivot)
                        .map(|i| roots[i]),
                );
                false
            } else {
                order.next.push_back(roots[first]);
                true
            }
        });
    }
}

struct SchedulerState {
    status: Vec<Status>,
    pure_ready: Vec<SlotId>,
    program_defaults: ProgramDefaults,
    coord_ready: BinaryHeap<Reverse<ReadyEffect>>,
    max_overlap: usize,
    waiting_on: Map<SlotId, Edge>,
    waiters: Map<WaitTarget, SmallVec<[SlotId; 4]>>,
    deferred_context: Option<SlotId>,
    selected_effect: Option<SlotId>,
    possible_cycle: bool,
    parked_drafts: Map<SlotId, Box<BodyDraft>>,
    diagnostics: DiagSink,
    primary_errors: usize,
    last_primary: Option<DiagId>,
    edges: Option<Vec<(SlotId, WaitTarget)>>,
}

impl SchedulerState {
    fn new(trace_deps: bool) -> Self {
        Self {
            status: Vec::new(),
            pure_ready: Vec::new(),
            program_defaults: ProgramDefaults::default(),
            coord_ready: BinaryHeap::new(),
            max_overlap: 0,
            waiting_on: Map::default(),
            waiters: Map::default(),
            deferred_context: None,
            selected_effect: None,
            possible_cycle: false,
            parked_drafts: Map::default(),
            diagnostics: DiagSink::default(),
            primary_errors: 0,
            last_primary: None,
            edges: trace_deps.then(Vec::new),
        }
    }

    fn status(&mut self, slot: SlotId) -> &mut Status {
        if self.status.len() <= slot.index() {
            self.status.resize(slot.index() + 1, Status::Unstarted);
        }
        &mut self.status[slot.index()]
    }

    fn demand(&mut self, executor: &mut impl Executor, key: FacetKey) -> Option<SlotId> {
        let table = executor.facets();
        let id = table.id(key)?;
        if table.slot(id).is_none() && *self.status(id) == Status::Unstarted {
            if let FacetKey::MemberSelection(site) = key
                && executor.defer_selector(site)
            {
                // The caller still waits on this exact producer. Ordering
                // its activation must not add edges to the wait graph.
                *self.status(id) = Status::Deferred;
            } else if let Some(setting) = executor.program_default(key) {
                self.program_defaults
                    .pending
                    .entry(setting)
                    .or_default()
                    .insert(id);
                self.program_defaults.plan = None;
                *self.status(id) = Status::Deferred;
            } else {
                self.enqueue(executor.facets(), id);
            }
        }
        Some(id)
    }

    // A setting can become supplied before its earlier readers have run. Do
    // not rescan all waiting trees on every link of an active supplier chain.
    fn advance_supplied(&mut self, executor: &mut impl Executor) -> bool {
        let changes = executor.take_setting_changes();
        if changes.guarded {
            self.program_defaults.plan = None;
        }
        let table = executor.facets();
        for setting in changes.supplied {
            if let Some(roots) = self.program_defaults.pending.remove(&setting) {
                let mut roots: Vec<_> = roots.into_iter().collect();
                roots.sort_unstable_by_key(|&id| ReadyEffect(table.task(id).priority, id));
                for id in roots {
                    self.enqueue(table, id);
                }
            }
        }
        if self.program_defaults.pending.is_empty() {
            self.program_defaults.plan = None;
        }
        !self.pure_ready.is_empty()
    }

    // A possible cycle may span several inputs. Retry the blocked reads
    // of the whole component before breaking it at its preferred pivot.
    fn retry_guard_lookups(
        &mut self,
        executor: &mut impl Executor,
        retries: &mut Map<SlotId, Vec<SlotId>>,
        roots: &[SlotId],
    ) -> bool {
        if retries.is_empty() {
            return false;
        }
        let mut readers = retries.remove(&roots[0]).unwrap_or_default();
        for peer in &roots[1..] {
            if let Some(others) = retries.remove(peer) {
                readers.extend(others);
            }
        }
        readers.sort_unstable_by_key(|&id| ReadyEffect(executor.facets().task(id).priority, id));
        readers.dedup();
        let mut retried = false;
        for reader in readers {
            let key = executor.facets().task(reader).key;
            // Detaching or adding a wait under a deferred root invalidates
            // the plan. A direct wake requires that root to have run.
            let edge = self.waiting_on[&reader];
            if executor.permit_cyclic_read(key, edge.target, edge.span, SelectorRead::Sibling) {
                self.detach(reader);
                self.enqueue(executor.facets(), reader);
                retried = true;
            }
        }
        retried
    }

    fn advance_program_defaults(&mut self, executor: &mut impl Executor) -> bool {
        if self.program_defaults.pending.is_empty() {
            return false;
        }
        let mut order = self
            .program_defaults
            .plan
            .take()
            .unwrap_or_else(|| Box::new(AdmissionOrder::build(self, executor)));
        // Drain effects between inputs. Skipping a supplied input keeps
        // the acyclic prefix valid, but removing any member of a cycle may
        // leave its former pivot strictly downstream of another member.
        let id = loop {
            if let Some(id) = order.next.pop_front() {
                if *self.status(id) == Status::Deferred {
                    if self.retry_guard_lookups(executor, &mut order.retries, &[id]) {
                        return true;
                    }
                    self.program_defaults.plan = Some(order);
                    break Some(id);
                }
            } else if let Some(&id) = order.cycle.first() {
                if order
                    .cycle
                    .iter()
                    .all(|&root| self.status[root.index()] == Status::Deferred)
                {
                    if self.retry_guard_lookups(executor, &mut order.retries, &order.cycle) {
                        return true;
                    }
                    order.cycle.clear();
                    if order.remaining.is_some() {
                        self.program_defaults.plan = Some(order);
                    }
                    break Some(id);
                }
                order.cycle.clear();
                if order.remaining.is_none() {
                    *order = AdmissionOrder::build(self, executor);
                }
            } else if let Some(mut graph) = order.remaining.take() {
                graph.prefix(&self.status, &mut order);
                if !order.cycle.is_empty() {
                    order.remaining = Some(graph);
                }
            } else {
                break None;
            }
        };
        let table = executor.facets();
        if let Some(id) = id {
            let setting = executor
                .program_default(table.task(id).key)
                .expect("unsupplied default");
            let roots = self
                .program_defaults
                .pending
                .get_mut(&setting)
                .expect("pending default");
            roots.remove(&id);
            if roots.is_empty() {
                self.program_defaults.pending.remove(&setting);
            }
            if self.program_defaults.pending.is_empty() {
                self.program_defaults.plan = None;
            }
            self.enqueue(table, id);
            return true;
        }
        // No admission needs these readers. Release each in its own lexical
        // instance: omission is not a request for a shared default value.
        let mut remaining: Vec<_> = self
            .program_defaults
            .pending
            .drain()
            .flat_map(|(_, roots)| roots)
            .collect();
        remaining.sort_unstable_by_key(|&id| ReadyEffect(table.task(id).priority, id));
        for id in remaining {
            self.enqueue(table, id);
        }
        true
    }

    fn invalidate_admission_order(&mut self, node: SlotId) {
        if let Some(order) = &self.program_defaults.plan
            && let Some(&root) = order.owners.get(&node)
            && self.status[root.index()] == Status::Deferred
        {
            self.program_defaults.plan = None;
        }
    }

    fn next_effect(&mut self, executor: &mut impl Executor) -> Option<SlotId> {
        if let Some(slot) = self.selected_effect.take() {
            return Some(slot);
        }
        while let Some(Reverse(ReadyEffect(_, slot))) = self.coord_ready.pop() {
            if let FacetKey::ComptimeEval(EvalKey::Site(eval)) = executor.facets().task(slot).key
                && executor.defer_selector_eval(eval)
            {
                *self.status(slot) = Status::Deferred;
            } else {
                return Some(slot);
            }
        }
        None
    }

    // Drain prerequisites of one site at a time: its publication may
    // admit children ahead of an already-created sibling evaluation.
    fn advance_selector(&mut self, executor: &mut impl Executor) -> bool {
        let Some(next) = executor.take_selector_work() else {
            return false;
        };
        let table = executor.facets();
        let slot = table.id(next).expect("active selector");
        match table.task(slot).lane {
            Lane::Pure => self.enqueue(table, slot),
            Lane::Coordinator => {
                *self.status(slot) = Status::Queued;
                self.selected_effect = Some(slot);
            },
        }
        true
    }

    fn enqueue<V>(&mut self, table: &FacetTable<V>, id: SlotId) {
        *self.status(id) = Status::Queued;
        let task = table.task(id);
        match task.lane {
            Lane::Pure => self.pure_ready.push(id),
            Lane::Coordinator => self
                .coord_ready
                .push(Reverse(ReadyEffect(task.priority, id))),
        }
    }

    fn issue_diagnostic(&mut self, diag: Diag) -> DiagId {
        let id = DiagId::from_u32(
            u32::try_from(self.diagnostics.as_slice().len()).expect("diagnostic overflow"),
        );
        if diag.severity == DiagSeverity::Error {
            if self.primary_errors == crate::diagnostics::PRIMARY_ERROR_LIMIT {
                // Additional failed facets still need a terminal poison value.
                return self.last_primary.expect("the primary budget is exhausted");
            }
            self.primary_errors += 1;
            self.last_primary = Some(id);
        }
        self.diagnostics.push(diag);
        id
    }

    /// Serial evaluation can discover a dependency on an already parked
    /// checker just as a pure check can. Commit both kinds of wave alike.
    fn commit<E: Executor>(
        &mut self,
        executor: &mut E,
        results: impl IntoIterator<Item = (SlotId, Work<E::Value>)>,
        mut opened: Opened,
    ) {
        let mut recheck = Vec::new();
        for (id, mut report) in results {
            executor.flush_bypasses(std::mem::take(&mut report.bypasses));
            let task = executor.facets().task(id);
            executor.before_publish(task, &mut report, &mut opened, &mut recheck);
            if let Outcome::Blocked(WaitTarget::Facet(mut dependency), _) = report.outcome {
                let mut caller = task.key;
                while executor.forward_partial(caller, dependency) {
                    let table = executor.facets();
                    let slot = table.id(dependency).expect("active dependency");
                    if table.task(slot).lane == Lane::Pure {
                        recheck.push(Recheck::Partial(dependency));
                        break;
                    }
                    // A serial effect may already be parked on its callee.
                    // Follow that edge without restarting the evaluator.
                    let Some(edge) = self.waiting_on.get(&slot) else {
                        break;
                    };
                    let WaitTarget::Facet(target) = edge.target else {
                        break;
                    };
                    caller = dependency;
                    dependency = target;
                }
            }
            self.finish(executor, id, report, opened.drain(..));
        }
        // A parked producer may now have a demanded partial result,
        // or have supplied one. Wait until all reports are committed:
        // the other end may have been running in this same wave.
        for request in recheck {
            let table = executor.facets();
            let (key, at) = match request {
                Recheck::Partial(key) => (key, None),
                Recheck::Selection(key, span) => (key, Some(span)),
            };
            let id = table.id(key).expect("active producer");
            if let Some(edge) = self.waiting_on.get(&id)
                && at.is_none_or(|span| {
                    edge.span == span
                        && matches!(edge.target, WaitTarget::Facet(FacetKey::MemberSelection(_)))
                })
            {
                self.detach(id);
                self.enqueue(table, id);
            }
        }
    }

    fn finish<V>(
        &mut self,
        executor: &mut impl Executor<Value = V>,
        id: SlotId,
        work: Work<V>,
        opened: impl Iterator<Item = WaitTarget>,
    ) {
        let mut missing = None;
        for demand in work.demands {
            if let Some(edges) = &mut self.edges {
                edges.push((id, demand.into()));
            }
            if self.demand(executor, demand).is_none() && missing.is_none() {
                missing = Some(demand);
            }
        }
        let table = executor.facets();
        if let Some(demand) = missing {
            let task = table.task(id);
            let diag = self.issue_diagnostic(diagnostic(
                task.file,
                task.span,
                "MISSING_PRODUCER",
                format!(
                    "{:?} requires an unregistered producer {demand:?}",
                    task.key
                ),
            ));
            self.complete(table, id, FacetSlot::Failed(diag));
            return;
        }
        for target in opened {
            self.wake(table, target);
        }
        match work.outcome {
            Outcome::VmWait(_) | Outcome::ImportWait(_) => {
                unreachable!("host waits outlive the scheduler wave")
            },
            Outcome::Exited(_) | Outcome::Interrupted => {
                unreachable!("terminal invocation never publishes a facet")
            },
            Outcome::Ready(result) => self.complete(table, id, FacetSlot::Ready(result)),
            Outcome::InferenceInput(owner, name) => {
                self.complete(table, id, FacetSlot::InferenceInput(owner, name))
            },
            Outcome::Failed(diag) => self.complete(table, id, FacetSlot::Failed(diag)),
            Outcome::Error(errors) => {
                // Dependents inherit one cause, but all independent errors
                // compete for the same workspace budget.
                let mut errors = errors.into_vec().into_iter();
                let diag = self.issue_diagnostic(errors.next().expect("primary diagnostic"));
                for error in errors {
                    self.issue_diagnostic(error);
                }
                self.complete(table, id, FacetSlot::Failed(diag));
            },
            Outcome::Blocked(target, span) => {
                if let Some(draft) = work.draft {
                    self.parked_drafts.insert(id, draft);
                }
                if let Some(edges) = &mut self.edges {
                    edges.push((id, target));
                }
                if self.satisfied(executor, target) {
                    self.enqueue(table, id);
                } else {
                    *self.status(id) = Status::Waiting;
                    let reverse = self.waiters.entry(target).or_default();
                    self.waiting_on.insert(id, Edge {
                        target,
                        span,
                        reverse_index: reverse.len(),
                    });
                    reverse.push(id);
                    if let WaitTarget::Facet(key) = target {
                        if let Some(to) = self.demand(executor, key) {
                            self.invalidate_admission_order(to);
                            if !self.possible_cycle && *self.status(to) == Status::Waiting {
                                self.possible_cycle = !executor.has_deferred_selectors()
                                    || self.may_close_cycle(executor.facets(), id, to);
                            }
                        }
                    } else {
                        self.possible_cycle = true;
                    }
                }
            },
        }
    }

    // A closing edge must reach an already parked producer. Many guards
    // (possibly via detached #runs) can all reach one such producer. Follow
    // just the new branch back to its unrequested root, not the shared tail
    // or the other guards. Each job has one outgoing wait, so a loop on this
    // walk must contain `to`. Leave joins and implicit barrier edges to SCC.
    fn may_close_cycle<V>(&self, table: &FacetTable<V>, mut from: SlotId, to: SlotId) -> bool {
        while from != to {
            let key = table.task(from).key;
            if matches!(key, FacetKey::ScopeMutator(_)) {
                return true;
            }
            let Some(callers) = self.waiters.get(&WaitTarget::Facet(key)) else {
                return false;
            };
            let [caller] = callers.as_slice() else {
                return true;
            };
            from = *caller;
        }
        true
    }

    fn satisfied<V>(&self, executor: &impl Executor<Value = V>, target: WaitTarget) -> bool {
        match target {
            WaitTarget::Facet(key) => executor.facets().get(key).is_some(),
            _ => executor.barrier_ready(target),
        }
    }

    fn complete<V>(&mut self, table: &FacetTable<V>, id: SlotId, result: FacetSlot<V>) {
        table.publish(id, result);
        *self.status(id) = Status::Complete;
        self.parked_drafts.remove(&id);
        self.wake(table, table.task(id).key.into());
    }

    fn wake<V>(&mut self, table: &FacetTable<V>, target: WaitTarget) {
        for id in self.waiters.remove(&target).into_iter().flatten() {
            if self
                .waiting_on
                .get(&id)
                .is_some_and(|edge| edge.target == target)
            {
                self.waiting_on.remove(&id);
                self.enqueue(table, id);
            }
        }
    }

    fn detach(&mut self, id: SlotId) {
        self.invalidate_admission_order(id);
        let Some(edge) = self.waiting_on.remove(&id) else {
            return;
        };
        let waiters = self
            .waiters
            .get_mut(&edge.target)
            .expect("waiting edge has a reverse index");
        let removed = waiters.swap_remove(edge.reverse_index);
        assert_eq!(removed, id);
        if let Some(&moved) = waiters.get(edge.reverse_index) {
            self.waiting_on
                .get_mut(&moved)
                .expect("reverse waiter has an edge")
                .reverse_index = edge.reverse_index;
        }
        if waiters.is_empty() {
            self.waiters.remove(&edge.target);
        }
    }

    fn waiting_ordered<V>(&self, table: &FacetTable<V>) -> Vec<(SlotId, Edge)> {
        let mut rows: Vec<_> = self
            .waiting_on
            .iter()
            .map(|(&id, &edge)| (id, edge))
            .collect();
        rows.sort_unstable_by_key(|(id, _)| (table.task(*id).priority, id.to_u32()));
        rows
    }

    fn context_request<V>(&mut self, table: &FacetTable<V>) -> Option<SlotId> {
        let frontier = WaitTarget::ContextFrontier;
        // A retry can add readers with earlier source positions. Keep the
        // original request as long as that task is still waiting for layout.
        if let Some(id) = self.deferred_context.take()
            && self
                .waiting_on
                .get(&id)
                .is_some_and(|edge| edge.target == frontier)
        {
            return Some(id);
        }
        self.waiters
            .get(&frontier)?
            .iter()
            .copied()
            .min_by_key(|&id| (table.task(id).priority, id.to_u32()))
    }

    fn seal_context<V>(
        &mut self,
        executor: &mut impl Executor<Value = V>,
        request: Option<SlotId>,
    ) -> bool {
        let frontier = WaitTarget::ContextFrontier;
        let blame = request.map(|id| executor.facets().task(id));
        if !blame.is_some_and(|task| executor.seal_barrier(frontier, task)) {
            return false;
        }
        self.wake(executor.facets(), frontier);
        true
    }

    /// Retry recoverable name cycles before committing the Context layout:
    /// sibling conditional loads may still admit ordinary #add_context fields.
    /// If only the frontier is awaited there is no cycle to look for.
    fn resolve_stall<V>(&mut self, executor: &mut impl Executor<Value = V>) -> bool {
        let request = self.context_request(executor.facets());
        let single_target = self.waiters.len() == 1;
        if single_target && self.seal_context(executor, request) {
            return true;
        }
        let table = executor.facets();
        let waiting = self.waiting_ordered(table);
        let positions: Map<_, _> = waiting
            .iter()
            .enumerate()
            .map(|(i, &(id, _))| (id, i))
            .collect();
        let mut choices = Vec::new();
        let mut graph: Vec<Vec<usize>> = waiting
            .iter()
            .enumerate()
            .map(|(index, (id, edge))| {
                let alternatives = executor.alternative_producers(table.task(*id).key);
                let producers = if alternatives.len() > 1 {
                    choices.push(index);
                    SmallVec::from_slice(alternatives)
                } else {
                    match edge.target {
                        WaitTarget::Facet(key) => SmallVec::from_slice(&[key]),
                        target => executor.barrier_producers(target),
                    }
                };
                let mut successors: Vec<_> = producers
                    .iter()
                    .filter_map(|&key| positions.get(&table.id(key)?).copied())
                    .collect();
                successors.sort_unstable();
                successors.dedup();
                successors
            })
            .collect();
        // A cyclic-looking setting can still be established by a different
        // supplier awaiting external source. Propagate that possibility back
        // through required edges (all) and alternative producers (any).
        let external = |edge: Edge| {
            matches!(
                edge.target,
                WaitTarget::Placeholder(..) | WaitTarget::InterceptName(_)
            )
        };
        let mut open = Vec::new();
        if !choices.is_empty() && waiting.iter().any(|&(_, edge)| external(edge)) {
            let external = waiting
                .iter()
                .enumerate()
                .filter_map(|(i, &(_, edge))| external(edge).then_some(i));
            open = wait_graph::park_open_choices(&mut graph, choices, external);
        }
        let components = wait_graph::cycles(&graph);
        // A wildcard footprint describes a possible name, not a required
        // value. Retry those reads against visible bindings before reporting
        // an SCC. A missing answer still waits, an observed answer is guarded
        // by the scope publication log, and exact facet edges stay intact.
        let mut retried = false;
        for component in &components {
            let selectors = component
                .iter()
                .filter(|&&i| {
                    matches!(
                        executor.facets().task(waiting[i].0).key,
                        FacetKey::MemberSelection(_)
                    )
                })
                .count();
            // Try all independent writers before taking an outer value.
            // A sibling may still discover its own bootstrap cycle on retry.
            // Only escalate a component where no reader can make progress.
            let permissions: &[SelectorRead] = match selectors {
                0 => &[SelectorRead::Sibling],
                1 => &[SelectorRead::Own],
                _ => &[SelectorRead::Sibling, SelectorRead::Fallback],
            };
            for &permission in permissions {
                let mut progress = false;
                for &index in component {
                    let (id, edge) = waiting[index];
                    if executor.permit_cyclic_read(
                        executor.facets().task(id).key,
                        edge.target,
                        edge.span,
                        permission,
                    ) {
                        self.detach(id);
                        self.enqueue(executor.facets(), id);
                        progress = true;
                    }
                }
                if progress {
                    retried = true;
                    break;
                }
            }
        }
        if retried || self.advance_program_defaults(executor) || self.advance_selector(executor) {
            self.deferred_context = request;
            return true;
        }
        if !single_target && self.seal_context(executor, request) {
            return true;
        }
        // Diagnose cycles or leaf stalls, leaving promised names and
        // unresolved reads in intercepted workspaces parked for future source.
        let table = executor.facets();
        let mut failed = Vec::new();
        if components.is_empty() {
            for (index, &(id, edge)) in waiting.iter().enumerate() {
                if !graph[index].is_empty() || external(edge) || open.get(index) == Some(&true) {
                    continue;
                }
                // A detached lexical reader waits for a partial publication,
                // not the owner's terminal facet, so failure didn't wake it.
                // Propagate that failure rather than inventing a missing owner.
                if matches!(
                    edge.target,
                    WaitTarget::ReadLocalPrefix(..) | WaitTarget::ReadLocalProcedure(..)
                ) && let [owner] = executor.barrier_producers(edge.target).as_slice()
                    && let Some(FacetSlot::Failed(diag)) = table.get(*owner)
                {
                    self.detach(id);
                    failed.push((id, *diag));
                    continue;
                }
                let task = table.task(id);
                let diag = self.issue_diagnostic(diagnostic(
                    task.file,
                    edge.span,
                    "MISSING_PRODUCER",
                    format!(
                        "{:?} is blocked on {:?}, which cannot be produced",
                        task.key, edge.target
                    ),
                ));
                self.detach(id);
                failed.push((id, diag));
            }
        } else {
            for &index in components.iter().flatten() {
                self.detach(waiting[index].0);
            }
            for component in components {
                let (head, edge) = waiting[component[0]];
                let task = table.task(head);
                let mut diag = diagnostic(
                    task.file,
                    edge.span,
                    "DEPENDENCY_CYCLE",
                    "semantic dependency cycle".into(),
                );
                for &index in &component {
                    let (id, edge) = waiting[index];
                    let from = table.task(id);
                    for &target in &graph[index] {
                        if component.binary_search(&target).is_ok() {
                            let to = table.task(waiting[target].0);
                            diag.notes.push(DiagNote::note(
                                Some((from.file, edge.span)),
                                format!(
                                    "{} waits for {}",
                                    executor.facet_label(from.key),
                                    executor.facet_label(to.key)
                                ),
                            ));
                        }
                    }
                }
                let failure = self.issue_diagnostic(diag);
                for index in component {
                    failed.push((waiting[index].0, failure));
                }
            }
        }
        let progressed = !failed.is_empty();
        for (id, diag) in failed {
            let task = executor.facets().task(id);
            let opened = executor.abandon(task);
            let table = executor.facets();
            self.complete(table, id, FacetSlot::Failed(diag));
            for target in opened {
                self.wake(table, target);
            }
        }
        progressed
    }
}

pub(crate) fn diagnostic(
    file: FileId,
    range: TextRange,
    code: &'static str,
    message: String,
) -> Diag {
    Diag {
        location: Some((file, range)),
        severity: DiagSeverity::Error,
        code,
        message,
        label: None,
        notes: Vec::new(),
    }
}

pub(crate) struct ScheduleReport {
    pub limit_reached: bool,
    pub diagnostics: Vec<Diag>,
    pub telemetry: Vec<WorkerTelemetry>,
    pub max_overlap: usize,
    pub edges: Option<Vec<(SlotId, WaitTarget)>>,
}

/// Budget one worker per grain, not per ready slot. A few short checks
/// (often retries of one blocked statement) cost less than the round trip
/// to sleeping workers. Count substantial bodies separately: even a pair
/// can dominate the wave. The declaration span is a scheduling hint only;
/// a header shares that span without checking the body.
fn pure_width<V>(table: &FacetTable<V>, queue: &[SlotId], jobs: u8) -> usize {
    const SHORT_PER_WORKER: usize = 8;
    const LARGE_DECL_BYTES: usize = 1024;
    let cap = queue.len().min(usize::from(jobs));
    if cap <= 1 || queue.len() >= cap * SHORT_PER_WORKER {
        return cap;
    }
    let large = queue
        .iter()
        .filter(|&&slot| {
            let task = table.task(slot);
            task.span.len() >= LARGE_DECL_BYTES
                && matches!(
                    task.key,
                    FacetKey::Body(..) | FacetKey::Value(_) | FacetKey::AggregateShape(_)
                )
        })
        .count();
    (large + (queue.len() - large) / SHORT_PER_WORKER).clamp(1, cap)
}

struct Batch<E> {
    executor: Arc<E>,
    fresh: Vec<SlotId>,
    next: AtomicUsize,
    active: AtomicUsize,
    max_overlap: AtomicUsize,
}

type Job = (SlotId, Option<Box<BodyDraft>>);
type Results<V> = Vec<(SlotId, Work<V>)>;

struct Packet<E> {
    batch: Arc<Batch<E>>,
    resumed: Vec<Job>,
}

/// A yield follows one serial effect and all pure work it unblocked. A
/// quiescent result may still have readers parked on future source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionStep {
    Yielded,
    Quiescent,
    /// An authored compile-time process exit; no more workspace steps may run.
    Exited(i32),
    /// A callback stopped the compilation. Finish the session to collect its result.
    Interrupted,
    #[doc(hidden)]
    HostWait,
}

impl SessionStep {
    pub(crate) fn nonterminal(self) -> Result<Self, crate::SessionError> {
        match self {
            Self::Exited(code) => Err(crate::SessionError::exit(code)),
            Self::Interrupted => Err(crate::SessionError::interrupted()),
            step => Ok(step),
        }
    }
}

struct PoolWorker<E: Executor> {
    dispatch: mpsc::SyncSender<Packet<E>>,
    receive: mpsc::Receiver<Results<E::Value>>,
    thread: std::thread::JoinHandle<WorkerTelemetry>,
}

impl<E: Executor> PoolWorker<E> {
    fn stop(self) -> std::thread::Result<WorkerTelemetry> {
        drop(self.dispatch);
        drop(self.receive);
        self.thread.join()
    }
}

impl<E: Executor + 'static> PoolWorker<E> {
    fn start(id: u8, mode: crate::TimingMode, clock: Option<Instant>) -> std::io::Result<Self> {
        let (dispatch, task) = mpsc::sync_channel::<Packet<E>>(1);
        let (done, receive) = mpsc::sync_channel::<Results<E::Value>>(1);
        let thread = std::thread::Builder::new()
            .name("jai-compiler".into())
            .stack_size(jai_base::COMPILER_STACK_SIZE)
            .spawn(move || {
                jai_base::initialize_stack_floor();
                let mut telemetry = WorkerTelemetry::new(mode);
                while let Ok(Packet { batch, resumed }) = task.recv() {
                    let mut results = Vec::new();
                    batch.active.fetch_add(1, AtomicOrdering::Relaxed);
                    batch.max_overlap.fetch_max(
                        batch.active.load(AtomicOrdering::Relaxed),
                        AtomicOrdering::Relaxed,
                    );
                    for (slot, draft) in resumed.into_iter() {
                        results.push((
                            slot,
                            check_job(&*batch.executor, slot, draft, id, &mut telemetry, clock),
                        ));
                    }
                    loop {
                        let index = batch.next.fetch_add(1, AtomicOrdering::Relaxed);
                        let Some(&slot) = batch.fresh.get(index) else {
                            break;
                        };
                        results.push((
                            slot,
                            check_job(&*batch.executor, slot, None, id, &mut telemetry, clock),
                        ));
                    }
                    batch.active.fetch_sub(1, AtomicOrdering::Relaxed);
                    drop(batch);
                    if done.send(results).is_err() {
                        break;
                    }
                }
                telemetry
            })?;
        Ok(Self {
            dispatch,
            receive,
            thread,
        })
    }
}

struct WorkerPool<E: Executor> {
    workers: Vec<PoolWorker<E>>,
    growth_refused: bool,
}

impl<E: Executor + 'static> WorkerPool<E> {
    fn available_width(
        &mut self,
        width: usize,
        mode: crate::TimingMode,
        clock: Option<Instant>,
    ) -> usize {
        self.grow_to(width, |id| PoolWorker::start(id, mode, clock))
    }

    // Width is a ceiling. Grow before dispatch; a refused spawn cannot leave
    // work in flight. Keep acquired workers and do not retry on every wave.
    fn grow_to(
        &mut self,
        width: usize,
        mut start: impl FnMut(u8) -> std::io::Result<PoolWorker<E>>,
    ) -> usize {
        while !self.growth_refused && self.workers.len() < width {
            let id = (self.workers.len() + 1) as u8;
            match start(id) {
                Ok(worker) => self.workers.push(worker),
                Err(_) => self.growth_refused = true,
            }
        }
        self.workers.len().min(width)
    }
}

impl<E: Executor> Drop for WorkerPool<E> {
    fn drop(&mut self) {
        for worker in self.workers.drain(..) {
            let _joined = worker.stop();
        }
    }
}

/// Only an import can restart its task. A VM activation resumes in place;
/// once its continuation moves to the session queue the slot stays reserved
/// through any further guest requests, until the session commits its report.
enum HostTask {
    Vm {
        slot: SlotId,
        pending: Option<RunWait>,
    },
    Import {
        slot: SlotId,
        request: MutatorId,
        issued: Option<u64>,
    },
}

/// The runner owns one workspace, its unresolved work, and its lazily spawned
/// pool. Across yields all workers are idle and hold no workspace reference.
pub(crate) struct Runner<E: Executor> {
    executor: Arc<E>,
    pool: WorkerPool<E>,
    state: SchedulerState,
    inline: WorkerTelemetry,
    coordinator: WorkerTelemetry,
    host_task: Option<HostTask>,
    jobs: u8,
    mode: crate::TimingMode,
    clock: Option<Instant>,
}

impl Runner<crate::workspace::Workspace> {
    /// A queued message can outlive its request if a caller advances the
    /// workspace before polling. Never give it authority over another task.
    pub(crate) fn issue_import(&mut self, id: MutatorId, sequence: u64) {
        if let Some(HostTask::Import {
            request, issued, ..
        }) = &mut self.host_task
            && *request == id
        {
            *issued = Some(sequence);
        }
    }

    pub(crate) fn provide_import(
        &mut self,
        sequence: u64,
        kind: u8,
        payload: Vec<u8>,
        response_site: Option<jai_base::DiagnosticSourceSpan>,
    ) -> Result<(), crate::SessionError> {
        let request = match self.host_task {
            Some(HostTask::Import {
                request, issued, ..
            }) if issued == Some(sequence) => request,
            _ => {
                return Err(crate::SessionError::Entry(
                    "provide_import requires an outstanding failed import".into(),
                ));
            },
        };
        let file = self
            .workspace_mut()
            .provide_module(request, kind, payload, response_site)?;
        self.retry_import(Some(file));
        Ok(())
    }

    /// Advancing without a response retries once with a definitive miss.
    pub(crate) fn expire_import(&mut self) {
        self.retry_import(None);
    }

    fn retry_import(&mut self, file: Option<FileId>) {
        if let Some(HostTask::Import { slot, request, .. }) = self.host_task {
            self.host_task = None;
            self.workspace_mut().import_answers.insert(request, file);
            self.state.enqueue(self.executor.facets(), slot);
        }
    }
}

impl<E: Executor + 'static> Runner<E> {
    pub(crate) fn new(
        mut executor: E,
        roots: impl IntoIterator<Item = FacetKey>,
        jobs: u8,
        mode: impl Into<crate::TimingMode>,
        deps: bool,
        clock: Option<Instant>,
    ) -> Self {
        let mode = mode.into();
        let mut state = SchedulerState::new(deps);
        for key in roots {
            assert!(
                state.demand(&mut executor, key).is_some(),
                "unregistered scheduler root: {key:?}"
            );
        }
        Self {
            executor: Arc::new(executor),
            pool: WorkerPool {
                workers: Vec::new(),
                growth_refused: false,
            },
            state,
            inline: WorkerTelemetry::new(mode),
            coordinator: WorkerTelemetry::new(mode),
            host_task: None,
            jobs,
            mode,
            clock,
        }
    }

    pub(crate) fn workspace(&self) -> &E {
        &self.executor
    }

    pub(crate) fn workspace_mut(&mut self) -> &mut E {
        Arc::get_mut(&mut self.executor).expect("pure workers released their batch")
    }

    pub(crate) fn vm_parked(&self) -> bool {
        matches!(self.host_task, Some(HostTask::Vm { .. }))
    }

    pub(crate) fn take_vm_wait(&mut self) -> Option<RunWait> {
        match &mut self.host_task {
            Some(HostTask::Vm { pending, .. }) => pending.take(),
            _ => None,
        }
    }

    pub(crate) fn complete_vm(
        &mut self,
        finish: impl FnOnce(&mut E, Task) -> Work<E::Value>,
    ) -> FacetKey {
        let Some(HostTask::Vm {
            slot,
            pending: None,
        }) = self.host_task.take()
        else {
            unreachable!("completion owns the suspended VM activation")
        };
        let executor = Arc::get_mut(&mut self.executor).expect("pure workers released their batch");
        let task = executor.facets().task(slot);
        let work = finish(executor, task);
        if matches!(work.outcome, Outcome::Ready(_)) {
            self.coordinator.add(jai_core::Counter::ComptimeRuns, 1);
        }
        self.state.commit(executor, [(slot, work)], Opened::new());
        task.key
    }

    pub(crate) fn wake(&mut self, target: WaitTarget) {
        self.state.wake(self.executor.facets(), target);
    }

    /// Only a new demand warrants another checking wave. An unpublished
    /// facet may already be waiting for input from an intercept.
    pub(crate) fn demand_new(&mut self, key: FacetKey) -> bool {
        let Some(id) = self.executor.facets().id(key) else {
            return false;
        };
        *self.state.status(id) == Status::Unstarted && self.demand_unpublished(key)
    }

    pub(crate) fn demand_unpublished(&mut self, key: FacetKey) -> bool {
        let executor = Arc::get_mut(&mut self.executor).expect("pure workers released their batch");
        executor.facets().get(key).is_none() && self.state.demand(executor, key).is_some()
    }

    pub(crate) fn diagnostics(&self) -> &[Diag] {
        self.state.diagnostics.as_slice()
    }

    pub(crate) fn has_errors(&self) -> bool {
        self.diagnostics()
            .iter()
            .any(|diag| diag.severity == DiagSeverity::Error)
    }

    /// Admit coordinator-owned work between pure batches. Already published
    /// roots remain terminal and are not replayed.
    pub(crate) fn admit<T, Err>(
        &mut self,
        add: impl FnOnce(&mut E) -> Result<(T, FacetKey), Err>,
    ) -> Result<T, Err> {
        let executor = Arc::get_mut(&mut self.executor).expect("pure workers released their batch");
        let (output, root) = add(executor)?;
        assert!(
            self.state.demand(executor, root).is_some(),
            "admission did not register its root"
        );
        Ok(output)
    }

    pub(crate) fn step_until_quiescent_or_yield(
        &mut self,
        effect_state: &mut E::Coordinator,
    ) -> SessionStep {
        if self.host_task.is_some() {
            return SessionStep::HostWait;
        }
        self.run_wave(Some(effect_state))
    }

    /// A read between waves may need pure ABI facts. Never run the next
    /// serial effect, seal a frontier, or resume a suspended host operation.
    pub(crate) fn drain_pure(&mut self) -> bool {
        if self.state.pure_ready.is_empty() {
            return false;
        }
        self.run_wave(None);
        true
    }

    fn run_wave(&mut self, mut effect_state: Option<&mut E::Coordinator>) -> SessionStep {
        let mut results = Vec::new();
        loop {
            // Repeated pure batches form one wave. Publication of a batch may
            // admit additional pure work; no effect runs before those drain.
            if !self.state.pure_ready.is_empty() {
                let queue = &mut self.state.pure_ready;
                let exclusive =
                    Arc::get_mut(&mut self.executor).expect("pure workers released their batch");
                for &slot in queue.iter() {
                    exclusive.prepare_pure(
                        exclusive.facets().task(slot),
                        self.state.parked_drafts.get_mut(&slot).map(Box::as_mut),
                    );
                }
                let requested = pure_width(exclusive.facets(), queue, self.jobs);
                // Width 1 normally runs inline. After a denied growth request,
                // one owned worker can also drain all resumed and fresh work.
                let width = if requested > 1 {
                    self.pool.available_width(requested, self.mode, self.clock)
                } else {
                    0
                };
                results.reserve(queue.len());
                if width == 0 {
                    self.state.max_overlap = self.state.max_overlap.max(1);
                    for slot in queue.drain(..) {
                        self.state.status[slot.index()] = Status::Running;
                        let draft = self.state.parked_drafts.remove(&slot);
                        results.push((
                            slot,
                            check_job(
                                &*self.executor,
                                slot,
                                draft,
                                0,
                                &mut self.inline,
                                self.clock,
                            ),
                        ));
                    }
                } else {
                    let mut resumed: Vec<Vec<Job>> = (0..width).map(|_| Vec::new()).collect();
                    let mut fresh = Vec::new();
                    // Fresh jobs are claimed dynamically. They must not count
                    // toward the stripe of statically assigned continuations.
                    let mut next = 0;
                    for slot in queue.drain(..) {
                        self.state.status[slot.index()] = Status::Running;
                        if let Some(draft) = self.state.parked_drafts.remove(&slot) {
                            resumed[next % width].push((slot, Some(draft)));
                            next += 1;
                        } else {
                            fresh.push(slot);
                        }
                    }
                    let batch = Arc::new(Batch {
                        executor: Arc::clone(&self.executor),
                        fresh,
                        next: AtomicUsize::new(0),
                        active: AtomicUsize::new(0),
                        max_overlap: AtomicUsize::new(0),
                    });
                    for (worker, resumed) in self.pool.workers.iter().zip(resumed) {
                        assert!(
                            worker
                                .dispatch
                                .send(Packet {
                                    batch: Arc::clone(&batch),
                                    resumed
                                })
                                .is_ok(),
                            "pure worker stopped"
                        );
                    }
                    for worker in &self.pool.workers[..width] {
                        results.extend(worker.receive.recv().expect("pure worker stopped"));
                    }
                    self.state.max_overlap = self
                        .state
                        .max_overlap
                        .max(batch.max_overlap.load(AtomicOrdering::Relaxed));
                    drop(batch);
                }
                let executor =
                    Arc::get_mut(&mut self.executor).expect("pure workers released their batch");
                results.sort_unstable_by_key(|(id, _)| {
                    (executor.facets().task(*id).priority, id.to_u32())
                });
                self.state
                    .commit(executor, results.drain(..), Opened::new());
                continue;
            }
            if effect_state.is_none() {
                return SessionStep::Yielded;
            }
            let executor = Arc::get_mut(&mut self.executor).expect("pure wave has ended");
            if let Some(slot) = self.state.next_effect(executor) {
                *self.state.status(slot) = Status::Running;
                let task = executor.facets().task(slot);
                let start = self
                    .clock
                    .and_then(|clock| self.coordinator.timestamp(clock));
                executor.limit_optional_work(self.state.primary_errors);
                let mut opened = Opened::new();
                let report = executor.coordinator(
                    effect_state.take().expect("one serial effect"),
                    task,
                    &mut opened,
                );
                if matches!(task.key, FacetKey::ComptimeEval(_))
                    && matches!(report.outcome, Outcome::Ready(_))
                {
                    self.coordinator.add(jai_core::Counter::ComptimeRuns, 1);
                }
                record(
                    &mut self.coordinator,
                    Phase::Comptime,
                    jai_core::telemetry::COORDINATOR_WORKER,
                    slot,
                    self.clock,
                    start,
                );
                self.host_task = Some(match report.outcome {
                    Outcome::VmWait(wait) => HostTask::Vm {
                        slot,
                        pending: Some(wait),
                    },
                    Outcome::ImportWait(request) => HostTask::Import {
                        slot,
                        request,
                        issued: None,
                    },
                    Outcome::Exited(code) => return SessionStep::Exited(code),
                    Outcome::Interrupted => return SessionStep::Interrupted,
                    _ => {
                        self.state.commit(executor, [(slot, report)], opened);
                        continue;
                    },
                });
                return SessionStep::HostWait;
            }
            if self.state.advance_supplied(executor) {
                continue;
            }
            // Recover wildcard bootstrap inputs before yielding to a later
            // sibling. Without a possible cycle, skip the graph walk.
            if (!std::mem::take(&mut self.state.possible_cycle) || self.state.waiting_on.is_empty())
                && (self.state.advance_program_defaults(executor)
                    || self.state.advance_selector(executor))
            {
                continue;
            }
            if self.state.waiting_on.is_empty() || !self.state.resolve_stall(executor) {
                return SessionStep::Quiescent;
            }
        }
    }

    pub(crate) fn into_parts(mut self) -> (E, ScheduleReport) {
        let observed: Vec<_> = self
            .pool
            .workers
            .drain(..)
            .map(|worker| worker.stop().expect("pure worker panicked"))
            .collect();
        let executor = Arc::into_inner(self.executor).expect("pure workers released the workspace");
        let report = ScheduleReport {
            limit_reached: self.state.primary_errors == crate::diagnostics::PRIMARY_ERROR_LIMIT,
            diagnostics: DiagSink::merge_and_sort([self.state.diagnostics]),
            telemetry: [self.inline]
                .into_iter()
                .chain(observed)
                .chain([self.coordinator])
                .collect(),
            max_overlap: self.state.max_overlap,
            edges: self.state.edges,
        };
        (executor, report)
    }
}

fn check_job<E: Executor>(
    executor: &E,
    slot: SlotId,
    draft: Option<Box<BodyDraft>>,
    worker_id: u8,
    telemetry: &mut WorkerTelemetry,
    epoch: Option<Instant>,
) -> Work<E::Value> {
    let start = epoch.and_then(|epoch| telemetry.timestamp(epoch));
    let task = executor.facets().task(slot);
    let result = executor.pure(task, draft);
    if matches!(task.key, FacetKey::Body(_, _)) {
        use jai_core::Counter;
        match result.outcome {
            Outcome::Ready(_) => telemetry.add(Counter::BodiesChecked, 1),
            Outcome::Blocked(..) => telemetry.add(Counter::BodiesBlocked, 1),
            _ => {},
        }
    }
    record(telemetry, Phase::Check, worker_id, slot, epoch, start);
    result
}

fn record(
    telemetry: &mut WorkerTelemetry,
    phase: Phase,
    worker: u8,
    slot: SlotId,
    epoch: Option<Instant>,
    start: Option<u64>,
) {
    if let Some(start_ns) = start
        && let Some(end_ns) = epoch.and_then(|epoch| telemetry.timestamp(epoch))
    {
        telemetry.record(PhaseSpan {
            phase,
            worker,
            flags: 0,
            entity_id: slot.to_u32(),
            start_ns,
            end_ns,
        });
    }
}

pub(crate) fn write_dot<V>(
    table: &FacetTable<V>,
    mut waits: Vec<(SlotId, WaitTarget)>,
    mut describe: impl FnMut(SlotId) -> Arc<str>,
    mut out: impl Write,
) -> io::Result<()> {
    waits.sort_by_cached_key(|(slot, target)| {
        (
            table.task(*slot).priority,
            slot.to_u32(),
            format!("{target:?}"),
        )
    });
    waits.dedup();
    writeln!(out, "digraph semantic_dependencies {{")?;
    // Debug keys also contain quoted source symbols, e.g. field names.
    let escape = |text: &str| text.replace('\\', "\\\\").replace('"', "\\\"");
    for (slot, task) in table.tasks.iter_enumerated() {
        let label = escape(&describe(slot));
        writeln!(
            out,
            "  f{} [label=\"{label}\\n{}\"];",
            slot.to_u32(),
            escape(&format!("{:?}", task.key))
        )?;
    }
    for (slot, target) in waits {
        let from = slot.to_u32();
        if let WaitTarget::Facet(key) = target
            && let Some(to) = table.id(key)
        {
            writeln!(out, "  f{from} -> f{};", to.to_u32())?;
        } else {
            writeln!(out, "  f{from} -> \"{}\";", escape(&format!("{target:?}")))?;
        }
    }
    writeln!(out, "}}")
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use jai_check::DefId;

    use super::*;

    #[test]
    fn admission_resumes_at_first_live_seed_after_each_pivot() {
        // Two interleaved cycles 0 <-> 2 and 1 <-> 3. Draining the
        // first component after pivot 0 would incorrectly run 2 before 1.
        let mut graph = OffersGraph::new((0..4).map(SlotId::from_u32).collect(), vec![
            vec![4],
            vec![5],
            vec![6],
            vec![7],
            vec![2],
            vec![3],
            vec![0],
            vec![1],
        ]);
        let mut status = [Status::Deferred; 4];
        let mut order = AdmissionOrder::default();
        for pivot in [0, 1] {
            graph.prefix(&status, &mut order);
            assert!(order.next.is_empty());
            assert_eq!(order.cycle[0].index(), pivot);
            order.cycle.clear();
            status[pivot] = Status::Complete;
        }
        graph.prefix(&status, &mut order);
        assert!(order.cycle.is_empty());
        assert_eq!(
            order
                .next
                .into_iter()
                .map(SlotId::index)
                .collect::<Vec<_>>(),
            [2, 3]
        );
    }

    #[test]
    fn supplied_peer_can_leave_the_pivot_downstream() {
        // 0 waits on 1, 1 on 2 and 2 on 0. Supplying 2 makes 1 first.
        let mut graph = OffersGraph::new((0..3).map(SlotId::from_u32).collect(), vec![
            vec![3],
            vec![4],
            vec![5],
            vec![1],
            vec![2],
            vec![0],
        ]);
        let mut order = AdmissionOrder::default();
        let mut status = [Status::Deferred; 3];
        graph.prefix(&status, &mut order);
        assert_eq!(order.cycle[0].index(), 0);
        order.cycle.clear();
        status[2] = Status::Complete;
        graph.prefix(&status, &mut order);
        assert!(order.cycle.is_empty());
        assert_eq!(
            order
                .next
                .into_iter()
                .map(SlotId::index)
                .collect::<Vec<_>>(),
            [1, 0]
        );
    }

    fn eval(index: u32) -> FacetKey {
        FacetKey::ComptimeEval(EvalKey::Site(EvalId::from_u32(index)))
    }
    fn pure(index: u32) -> FacetKey {
        FacetKey::Value(DefId::from_u32(index))
    }

    struct Fixture {
        table: FacetTable<u32>,
        rendezvous: Option<Barrier>,
        /// When present, each check parks its own draft on the first effect.
        drafts: Option<[AtomicUsize; 4]>,
        effects: Vec<FacetKey>,
    }

    impl Fixture {
        fn new(jobs: u8, span_len: usize) -> Self {
            let mut table = FacetTable::default();
            for i in [3, 1, 0, 2] {
                for (key, lane) in [(pure(i), Lane::Pure), (eval(i), Lane::Coordinator)] {
                    table.register(Task {
                        key,
                        lane,
                        priority: CausalPriorityKey {
                            byte_offset: i,
                            ..Default::default()
                        },
                        file: FileId(0),
                        span: TextRange::new(i as usize, i as usize + span_len),
                    });
                }
            }
            Self {
                table,
                rendezvous: (jobs == 4).then(|| Barrier::new(4)),
                drafts: None,
                effects: Vec::new(),
            }
        }
    }

    impl Executor for Fixture {
        type Value = u32;
        type Coordinator = ();
        fn facets(&self) -> &FacetTable<u32> {
            &self.table
        }
        fn pure(&self, task: Task, draft: Option<Box<BodyDraft>>) -> Work<u32> {
            let FacetKey::Value(id) = task.key else {
                unreachable!()
            };
            if let Some(drafts) = &self.drafts {
                let slot = &drafts[id.to_u32() as usize];
                let address = |draft: &BodyDraft| std::ptr::from_ref(draft).addr();
                // All four continuations wake together, forcing a resumed
                // batch wider than each partially admitted test pool.
                let dependency = eval(0);
                if self.table.get(dependency).is_some() {
                    let original = slot.load(AtomicOrdering::Relaxed);
                    assert_ne!(original, 0, "body did not park a draft");
                    assert_eq!(draft.as_deref().map(address), Some(original));
                    return Outcome::Ready(id.to_u32() % 2).into();
                }
                assert!(draft.is_none());
                let draft: Box<BodyDraft> = Box::default();
                assert_eq!(slot.swap(address(&draft), AtomicOrdering::Relaxed), 0);
                let mut blocked = Work::from(Outcome::Blocked(dependency.into(), task.span));
                blocked.draft = Some(draft);
                return blocked;
            }
            // Two independent consumers of each effect. Rendezvous forces
            // real overlapping checks on the parallel run, not just queued jobs.
            let dependency = eval(id.to_u32() % 2);
            let Some(answer) = self.table.get(dependency) else {
                if let Some(barrier) = &self.rendezvous {
                    barrier.wait();
                }
                return Outcome::Blocked(dependency.into(), task.span).into();
            };
            match answer {
                FacetSlot::Ready(value) => Outcome::Ready(*value).into(),
                FacetSlot::InferenceInput(owner, name) => {
                    Outcome::InferenceInput(*owner, *name).into()
                },
                FacetSlot::Failed(id) => Outcome::Failed(*id).into(),
            }
        }
        fn coordinator(&mut self, _: &mut (), task: Task, _: &mut Opened) -> Work<u32> {
            self.effects.push(task.key);
            Outcome::Ready(task.priority.byte_offset).into()
        }
    }

    #[test]
    fn short_checks_run_inline_without_starting_workers() {
        let fixture = Fixture::new(1, 20);
        let roots = [pure(3), pure(1), pure(2), pure(0)];
        let mut runner = Runner::new(fixture, roots, 4, false, false, None);
        while runner.step_until_quiescent_or_yield(&mut ()) == SessionStep::Yielded {}
        assert!(runner.pool.workers.is_empty());
        let (workspace, report) = runner.into_parts();
        assert_eq!(report.max_overlap, 1);
        assert_eq!(workspace.effects, [eval(0), eval(1)]);
        assert!(
            roots
                .iter()
                .all(|&key| matches!(workspace.table.get(key), Some(FacetSlot::Ready(_))))
        );
    }

    #[test]
    fn refused_growth_uses_only_admitted_workers_without_losing_work() {
        use std::io;

        jai_base::run_on_compiler_stack(|| {
            let roots = [pure(3), pure(1), pure(2), pure(0)];
            for admitted in [0, 1, 2] {
                // A fixed-width rendezvous would make optional parallelism a
                // requirement. Keep the dependencies and effects but no barrier.
                let mut fixture = Fixture::new(1, 4096);
                fixture.drafts = Some(Default::default());
                let queue = roots.map(|key| fixture.table.id(key).unwrap());
                assert_eq!(pure_width(&fixture.table, &queue, 4), 4);
                let mut runner = Runner::new(
                    fixture,
                    roots.into_iter().chain([eval(1)]),
                    4,
                    false,
                    false,
                    None,
                );
                assert_eq!(
                    runner.pool.grow_to(4, |id| {
                        if usize::from(id) > admitted {
                            Err(io::Error::from(io::ErrorKind::WouldBlock))
                        } else {
                            PoolWorker::start(id, crate::TimingMode::Off, None)
                        }
                    }),
                    admitted,
                );
                assert_eq!(
                    runner
                        .pool
                        .grow_to(4, |_| panic!("refused growth must not retry")),
                    admitted,
                );
                while runner.step_until_quiescent_or_yield(&mut ()) == SessionStep::Yielded {}
                let (workspace, report) = runner.into_parts();
                assert!(report.diagnostics.is_empty());
                assert_eq!(report.telemetry.len(), admitted + 2);
                assert_eq!(workspace.effects, [eval(0), eval(1)]);
                for (key, expected) in roots.into_iter().zip([1, 1, 0, 0]) {
                    assert!(
                        matches!(workspace.table.get(key), Some(FacetSlot::Ready(value)) if *value == expected),
                        "wrong value for {key:?}"
                    );
                }
            }
        });
    }

    #[test]
    fn parallel_workers_overlap_but_effects_execute_once_in_canonical_order() {
        let roots = [pure(3), pure(1), pure(2), pure(0)];
        for jobs in [1, 4] {
            let fixture = Fixture::new(jobs, 4096);
            // Fail before entering the rendezvous if dispatch cannot fill it.
            let queue = roots.map(|key| fixture.table.id(key).unwrap());
            assert_eq!(pure_width(&fixture.table, &queue, jobs), usize::from(jobs));
            let mut runner = Runner::new(fixture, roots, jobs, false, true, None);
            if jobs > 1 {
                assert_eq!(
                    runner
                        .pool
                        .available_width(usize::from(jobs), runner.mode, runner.clock),
                    usize::from(jobs),
                    "the rendezvous needs every worker before any work is dispatched",
                );
            }
            while runner.step_until_quiescent_or_yield(&mut ()) == SessionStep::Yielded {}
            let (workspace, report) = runner.into_parts();
            assert!(report.diagnostics.is_empty());
            assert_eq!(report.max_overlap, usize::from(jobs));
            assert_eq!(workspace.effects, [eval(0), eval(1)]);
            assert_eq!(
                report
                    .telemetry
                    .iter()
                    .map(|worker| worker.count(jai_core::Counter::ComptimeRuns))
                    .sum::<u64>(),
                2
            );
            assert!(matches!(
                workspace.table.get(pure(0)),
                Some(FacetSlot::Ready(0))
            ));
            assert!(matches!(
                workspace.table.get(pure(2)),
                Some(FacetSlot::Ready(0))
            ));
        }
    }
}
