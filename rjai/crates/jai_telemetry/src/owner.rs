//! Synchronous compiler owner intervals on the current thread. A command explicitly
//! attaches its recorder on each participating thread; ordinary library calls have none.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::num::NonZeroU64;
use std::time::Instant;

use serde::Serialize;

use crate::milestone::{MilestoneName, ThreadSample};
use crate::trace::{InstantEvent, MIN_WALL_NS, TraceEvent, TraceSlice};
use crate::{Event, TelemetryHandle};

macro_rules! identities {
    ($name:ident { $($item:ident => $wire:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[repr(usize)]
        pub enum $name { $($item),+ }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$item),+];

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$item => $wire),+ }
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }
    };
}

identities!(Owner {
    Command => "command",
    SourceDiscovery => "source_discovery",
    ParseSource => "parse_source",
    LowerHir => "lower_hir",
    LowerTemplateHir => "lower_template_hir",
    SourceGlobalSlot => "source_global_slot",
    DeclarationWork => "declaration_work",
    DeclarationReadiness => "declaration_readiness",
    OriginalAction => "original_action",
    ReceiverTrace => "receiver_trace",
    NamespaceEvaluate => "namespace_evaluate",
    AnswerProject => "answer_project",
    LookupReadRetain => "lookup_read_retain",
    UsingDiscovery => "using_discovery",
    NamespaceStageMerge => "namespace_stage_merge",
    NamespaceIndex => "namespace_index",
    CheckingView => "checking_view",
    FactCapture => "fact_capture",
    FactReplay => "fact_replay",
    ProjectionValidation => "projection_validation",
    StoreAdmission => "store_admission",
    HeaderPass => "header_pass",
    HeaderMacroDiscovery => "header_macro_discovery",
    BodyCheck => "body_check",
    BodyLower => "body_lower",
    ComptimePump => "comptime_pump",
    ImportAdmission => "import_admission",
    Metadata => "metadata",
    HirBacking => "hir_backing",
});

identities!(Work {
    LookupRequests => "lookup_requests",
    LookupEvaluations => "lookup_evaluations",
    LookupOwnedActivity => "lookup_owned_activity",
    LookupSelectorRetry => "lookup_selector_retry",
    LookupImplicitRetry => "lookup_implicit_retry",
    LookupAppendRetry => "lookup_append_retry",
    LookupRetainedReplay => "lookup_retained_replay",
    LookupCheckingReplay => "lookup_checking_replay",
    LookupOperatorAlias => "lookup_operator_alias",
    LookupOtherProducer => "lookup_other_producer",
    LookupReady => "lookup_ready",
    LookupPending => "lookup_pending",
    LookupAwaitingSource => "lookup_awaiting_source",
    LookupRefused => "lookup_refused",
    LookupReceiverRepeats => "lookup_receiver_repeats",
    LookupExactReadyRepeats => "lookup_exact_ready_repeats",
    LookupExactDeferredRepeats => "lookup_exact_deferred_repeats",
    LookupUnscopedEvaluations => "lookup_unscoped_evaluations",
    LookupUntrackedKeys => "lookup_untracked_keys",
    LookupReadFactsOffered => "lookup_read_facts_offered",
    LookupReadFactsSelected => "lookup_read_facts_selected",
    LookupReadFactsReused => "lookup_read_facts_reused",
    LookupCandidatesReturned => "lookup_candidates_returned",
    LookupDeclarationRows => "lookup_declaration_rows",
    LookupScopeRows => "lookup_scope_rows",
    LookupDeclarationIndexProbes => "lookup_declaration_index_probes",
    LookupDeclarationIndexRows => "lookup_declaration_index_rows",
    LookupScopeIndexProbes => "lookup_scope_index_probes",
    LookupScopeIndexRows => "lookup_scope_index_rows",
    ExecutableBodyOwnerIndexProbes => "executable_body_owner_index_probes",
    ExecutableBodyOwnerCandidateRows => "executable_body_owner_candidate_rows",
    HirLowerings => "hir_lowerings",
    HirTemplateLowerings => "hir_template_lowerings",
    HirOccurrenceIndexBuilds => "hir_occurrence_index_builds",
    HirOccurrenceIndexRows => "hir_occurrence_index_rows",
    HirUsingScopeIndexBuilds => "hir_using_scope_index_builds",
    HirUsingScopeIndexRows => "hir_using_scope_index_rows",
    HirUsingDeclarationIndexRows => "hir_using_declaration_index_rows",
    LookupStatementRows => "lookup_statement_rows",
    LookupUsingOccurrences => "lookup_using_occurrences",
    LookupBucketRowsTested => "lookup_bucket_rows_tested",
    LookupBucketRowsSelected => "lookup_bucket_rows_selected",
    LookupScopePathLength => "lookup_scope_path_length",
    UsingNormalizationPrefix => "using_normalization_prefix",
    UsingFinalSelection => "using_final_selection",
    UsingReceiverTrace => "using_receiver_trace",
    StoreReceiptMerges => "store_receipt_merges",
    MemberInputReceiptMerges => "member_input_receipt_merges",
    StoreValueClosures => "store_value_closures",
    NamespaceStageSameRoot => "namespace_stage_same_root",
    NamespaceStageMapScans => "namespace_stage_map_scans",
    NamespaceStageRowsVisited => "namespace_stage_rows_visited",
    NamespaceStageRowsInserted => "namespace_stage_rows_inserted",
    NamespaceStageRowsReused => "namespace_stage_rows_reused",
    NamespaceIndexBuilds => "namespace_index_builds",
    NamespaceIndexMerges => "namespace_index_merges",
    UnitLexicalSliceFills => "unit_lexical_slice_fills",
    UnitLexicalEmptySliceFills => "unit_lexical_empty_slice_fills",
    UnitLexicalDeclarationRows => "unit_lexical_declaration_rows",
    UnitLexicalScopeRows => "unit_lexical_scope_rows",
    UnitLexicalStatementRows => "unit_lexical_statement_rows",
    NamespaceLexicalSliceFills => "namespace_lexical_slice_fills",
    NamespaceLexicalEmptySliceFills => "namespace_lexical_empty_slice_fills",
    NamespaceLexicalDeclarationRows => "namespace_lexical_declaration_rows",
    NamespaceLexicalScopeRows => "namespace_lexical_scope_rows",
    NamespaceLexicalStatementRows => "namespace_lexical_statement_rows",
    UnitConditionalMemoMisses => "unit_conditional_memo_misses",
    UnitConditionalScopesFilled => "unit_conditional_scopes_filled",
    UnitConditionalMemoInvalidated => "unit_conditional_memo_invalidated",
    UnitConditionalLiveFallbacks => "unit_conditional_live_fallbacks",
    UnitConditionalDependency => "unit_conditional_dependency",
    NamespaceConditionalMemoMisses => "namespace_conditional_memo_misses",
    NamespaceConditionalScopesFilled => "namespace_conditional_scopes_filled",
    NamespaceConditionalMemoInvalidated => "namespace_conditional_memo_invalidated",
    LexicalConditionalMutation => "lexical_conditional_mutation",
    LexicalDeclarationWrites => "lexical_declaration_writes",
    LexicalScopeWrites => "lexical_scope_writes",
    LexicalStatementWrites => "lexical_statement_writes",
    LexicalExpressionWrites => "lexical_expression_writes",
    ViewRecordsCaptured => "view_records_captured",
    ViewRecordsReplayed => "view_records_replayed",
    ProjectionsValidated => "projections_validated",
    HeaderDemandsIssued => "header_demands_issued",
    HeaderDemandsJoined => "header_demands_joined",
    HeaderDemandsSuperseded => "header_demands_superseded",
    HeaderDemandsReelected => "header_demands_reelected",
    ImportAliasValueHeaderElections => "import_alias_value_header_elections",
    BodyIssuedImportHeaderSelections => "body_issued_import_header_selections",
    ImportedValueDeclaredTypeRefreshes => "imported_value_declared_type_refreshes",
    ImportedValueSymbolicArrayRefreshes => "imported_value_symbolic_array_refreshes",
    SourceMemberHeaderElections => "source_member_header_elections",
    ValueDemandsIssued => "value_demands_issued",
    ValueDemandsJoined => "value_demands_joined",
    ValueDemandsSuperseded => "value_demands_superseded",
    ValueDemandsReelected => "value_demands_reelected",
    HeaderMacroAttempts => "header_macro_attempts",
    HeaderDeclarationVisits => "header_declaration_visits",
    HeaderRootVisits => "header_root_visits",
    HeaderArenaExpressions => "header_arena_expressions",
    HeaderCallsCollected => "header_calls_collected",
    HeaderSitesAdmitted => "header_sites_admitted",
    HeaderCalleeProbes => "header_callee_probes",
    HeaderCalleeResumes => "header_callee_resumes",
});

identities!(LookupVisibilityRoute {
    LexicalImport => "lexical_import",
    LexicalLoad => "lexical_load",
    NamedAlias => "named_alias",
    Evidence => "evidence",
});

/// Count actual exact-name plan work, partitioned by evaluator caller and route.
/// `max_passes` is for one exact route within one evaluation, not the number of
/// distinct routes an evaluation legitimately visits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct LookupVisibilityWork {
    pub routes_read: u64,
    pub passes: u64,
    pub max_passes: u64,
    pub edges_walked: u64,
    pub activity_bucket_inspections: u64,
    pub activity_extra_scopes: u64,
    pub member_rows_tested: u64,
    pub scope_versions: u64,
    pub name_dependencies: u64,
}

impl LookupVisibilityWork {
    pub fn merge(&mut self, other: Self) {
        self.routes_read = self.routes_read.saturating_add(other.routes_read);
        self.passes = self.passes.saturating_add(other.passes);
        self.max_passes = self.max_passes.max(other.max_passes);
        self.edges_walked = self.edges_walked.saturating_add(other.edges_walked);
        self.activity_bucket_inspections = self
            .activity_bucket_inspections
            .saturating_add(other.activity_bucket_inspections);
        self.activity_extra_scopes = self
            .activity_extra_scopes
            .saturating_add(other.activity_extra_scopes);
        self.member_rows_tested = self
            .member_rows_tested
            .saturating_add(other.member_rows_tested);
        self.scope_versions = self.scope_versions.saturating_add(other.scope_versions);
        self.name_dependencies = self
            .name_dependencies
            .saturating_add(other.name_dependencies);
    }
}

pub(crate) type LookupVisibilityTotals =
    BTreeMap<Work, BTreeMap<LookupVisibilityRoute, LookupVisibilityWork>>;

/// Flush a completed evaluation's counters; never used on the no-telemetry path.
#[cold]
pub fn record_lookup_visibility(
    caller: Work,
    route: LookupVisibilityRoute,
    work: LookupVisibilityWork,
) {
    RECORDING.with_borrow_mut(|recording| {
        if let Some(rec) = recording {
            rec.lookup_visibility
                .entry(caller)
                .or_default()
                .entry(route)
                .or_default()
                .merge(work);
        }
    });
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct OwnerTotals {
    pub calls: u64,
    pub wall_ns: u64,
    pub self_wall_ns: u64,
    pub cpu_ns: Option<u64>,
    pub self_cpu_ns: Option<u64>,
    pub allocated_bytes: Option<u64>,
    pub self_allocated_bytes: Option<u64>,
}

impl Owner {
    fn trace_self(self) -> bool {
        matches!(
            self,
            Self::HeaderPass
                | Self::BodyLower
                | Self::NamespaceEvaluate
                | Self::ComptimePump
                | Self::Metadata
        )
    }
}

impl OwnerTotals {
    pub(crate) fn merge(&mut self, other: Self) {
        fn sum(a: Option<u64>, b: Option<u64>) -> Option<u64> {
            match (a, b) {
                (Some(a), Some(b)) => Some(a.saturating_add(b)),
                (a, b) => a.or(b),
            }
        }
        self.calls = self.calls.saturating_add(other.calls);
        self.wall_ns = self.wall_ns.saturating_add(other.wall_ns);
        self.self_wall_ns = self.self_wall_ns.saturating_add(other.self_wall_ns);
        self.cpu_ns = sum(self.cpu_ns, other.cpu_ns);
        self.self_cpu_ns = sum(self.self_cpu_ns, other.self_cpu_ns);
        self.allocated_bytes = sum(self.allocated_bytes, other.allocated_bytes);
        self.self_allocated_bytes = sum(self.self_allocated_bytes, other.self_allocated_bytes);
    }
}

#[derive(Clone, Copy, Default)]
struct Stamp {
    wall: u64,
    cpu: Option<u64>,
    allocated: Option<u64>,
}

impl Stamp {
    fn now(started: Instant) -> Self {
        Self {
            wall: nanos(started.elapsed().as_nanos()),
            cpu: thread_cpu_ns(),
            allocated: ALLOCATED.get(),
        }
    }

    fn elapsed_since(self, earlier: Self) -> Self {
        Self {
            wall: self.wall.saturating_sub(earlier.wall),
            cpu: self.cpu.zip(earlier.cpu).map(|(a, b)| a.saturating_sub(b)),
            allocated: self
                .allocated
                .zip(earlier.allocated)
                .map(|(a, b)| a.saturating_sub(b)),
        }
    }

    fn add(&mut self, other: Self) {
        self.wall = self.wall.saturating_add(other.wall);
        if let Some(other) = other.cpu {
            self.cpu = Some(self.cpu.unwrap_or_default().saturating_add(other));
        }
        if let Some(other) = other.allocated {
            self.allocated = Some(self.allocated.unwrap_or_default().saturating_add(other));
        }
    }
}

fn nanos(value: u128) -> u64 {
    value.min(u128::from(u64::MAX)) as u64
}

#[cfg(target_os = "linux")]
fn thread_cpu_ns() -> Option<u64> {
    use rustix::time::{ClockId, clock_gettime};
    let t = clock_gettime(ClockId::ThreadCPUTime);
    Some(
        (t.tv_sec as u64)
            .saturating_mul(1_000_000_000)
            .saturating_add(t.tv_nsec as u64),
    )
}

#[cfg(not(target_os = "linux"))]
fn thread_cpu_ns() -> Option<u64> {
    None
}

struct ThreadRecording {
    handle: TelemetryHandle,
    started: Instant,
    totals: [OwnerTotals; Owner::ALL.len()],
    work: [u64; Work::ALL.len()],
    hir_lowerings: BTreeMap<HirLoweringKey, u64>,
    lookup_visibility: LookupVisibilityTotals,
    stack: Vec<Frame>,
    thread: u32,
    collect_trace: bool,
    trace: Vec<TraceEvent>,
}

thread_local! {
    static NEXT_SPAN: Cell<u64> = const { Cell::new(1) };
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static RECORDING: RefCell<Option<ThreadRecording>> = const { RefCell::new(None) };
    static ALLOCATED: Cell<Option<u64>> = const { Cell::new(None) };
}

/// The disabled path does not acquire a lock, allocate, or read a clock.
#[inline]
pub fn recording() -> bool {
    ACTIVE.get()
}

/// Add visits at the operation that actually examines the rows, not their input size.
#[inline]
pub fn count(work: Work, amount: usize) {
    if recording() {
        count_active(work, amount as u64);
    }
}

#[cold]
#[inline(never)]
fn count_active(work: Work, amount: u64) {
    RECORDING.with_borrow_mut(|recording| {
        if let Some(rec) = recording {
            rec.work[work as usize] = rec.work[work as usize].saturating_add(amount);
        }
    });
}

/// Count one actual HIR lowering, including lowerings outside workspace preparation.
#[inline]
pub fn record_hir_lowering(file: u32, revision: u64, template: bool) {
    if recording() {
        record_hir_lowering_active(HirLoweringKey {
            file,
            revision,
            template,
        });
    }
}

#[cold]
#[inline(never)]
fn record_hir_lowering_active(key: HirLoweringKey) {
    RECORDING.with_borrow_mut(|recording| {
        if let Some(rec) = recording {
            rec.work[Work::HirLowerings as usize] += 1;
            if key.template {
                rec.work[Work::HirTemplateLowerings as usize] += 1;
            }
            *rec.hir_lowerings.entry(key).or_default() += 1;
        }
    });
}

/// Flush one completed local accumulation. The caller must not include rows
/// that its enclosing operation did not visit.
#[inline]
pub fn count_batch<const N: usize>(counts: [(Work, usize); N]) {
    if recording() {
        count_batch_active(&counts);
    }
}

#[cold]
#[inline(never)]
fn count_batch_active(counts: &[(Work, usize)]) {
    RECORDING.with_borrow_mut(|recording| {
        if let Some(rec) = recording {
            for &(kind, amount) in counts {
                let total = &mut rec.work[kind as usize];
                *total = total.saturating_add(amount as u64);
            }
        }
    });
}

/// Record a structured timeline event without carrying source text or debug dumps.
#[inline]
pub fn event(event: Event) {
    if recording() {
        event_active(event);
    }
}

#[cold]
#[inline(never)]
fn event_active(event: Event) {
    RECORDING.with_borrow_mut(|recording| {
        if let Some(rec) = recording
            && rec.collect_trace
            && rec.handle.reserve_trace_event()
        {
            without_allocation_count(|| {
                rec.trace.push(TraceEvent::Instant(InstantEvent {
                    event,
                    thread: rec.thread,
                    timestamp: nanos(rec.started.elapsed().as_nanos()),
                }));
            });
        }
    });
}

/// Cumulative successful Rust allocation requests on this thread. Call from the
/// executable's allocator only; this accounting does not allocate or call back into it.
#[inline]
pub fn record_allocation(bytes: usize) {
    let _accounted = ALLOCATED.try_with(|allocated| {
        if let Some(before) = allocated.get() {
            allocated.set(Some(before.saturating_add(bytes as u64)));
        }
    });
}

fn without_allocation_count<T>(operation: impl FnOnce() -> T) -> T {
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ALLOCATED.set(self.0);
        }
    }
    let _restore = Restore(ALLOCATED.replace(None));
    operation()
}

/// Attach the selected command recorder for a compiler thread's synchronous work.
/// Nested attachments restore the previous recording, including on unwind.
pub fn record_on_thread<R>(handle: Option<&TelemetryHandle>, operation: impl FnOnce() -> R) -> R {
    let Some(handle) = handle else {
        return operation();
    };
    let Some((started, allocations, thread, collect_trace)) = handle.owner_settings() else {
        return operation();
    };
    let previous = RECORDING.replace(Some(ThreadRecording {
        handle: handle.clone(),
        started,
        totals: [OwnerTotals::default(); Owner::ALL.len()],
        work: [0; Work::ALL.len()],
        hir_lowerings: BTreeMap::new(),
        lookup_visibility: BTreeMap::new(),
        stack: Vec::new(),
        thread,
        collect_trace,
        trace: Vec::new(),
    }));
    let _attachment = Attachment(previous, ALLOCATED.replace(allocations.then_some(0)));
    ACTIVE.set(true);
    operation()
}

/// Capture a cumulative sample at a successful compiler boundary. Duplicate
/// file and module seals retain the first sample in the command.
pub fn milestone(name: MilestoneName<&str>) {
    if recording() {
        RECORDING.with_borrow(|recording| {
            if let Some(rec) = recording {
                without_allocation_count(|| {
                    rec.handle.milestone(name, rec.thread, || rec.sample())
                });
            }
        });
    }
}

pub(crate) fn milestone_for(handle: &TelemetryHandle, name: MilestoneName<&str>) {
    RECORDING.with_borrow(|recording| {
        if let Some(rec) = recording
            && handle.same_recorder(&rec.handle)
        {
            without_allocation_count(|| handle.milestone(name, rec.thread, || rec.sample()));
        }
    });
}

/// Publish this worker's local totals before signalling a synchronous handoff.
/// A following milestone can include work that is parked but has not detached.
pub fn checkpoint_thread() {
    if recording() {
        RECORDING.with_borrow(|recording| {
            if let Some(rec) = recording {
                without_allocation_count(|| rec.handle.checkpoint_thread(rec.thread, rec.sample()));
            }
        });
    }
}

impl ThreadRecording {
    fn trace_self(&mut self, owner: Owner, start: Stamp, end: Stamp, depth: usize) {
        if !owner.trace_self()
            || end.wall.saturating_sub(start.wall) < MIN_WALL_NS
            || !self.handle.reserve_trace_event()
        {
            return;
        }
        let own = end.elapsed_since(start);
        without_allocation_count(|| {
            self.trace.push(TraceEvent::Slice(TraceSlice {
                owner,
                thread: self.thread,
                depth,
                started: start.wall,
                totals: OwnerTotals {
                    calls: 1,
                    wall_ns: own.wall,
                    self_wall_ns: own.wall,
                    cpu_ns: own.cpu,
                    self_cpu_ns: own.cpu,
                    allocated_bytes: own.allocated,
                    self_allocated_bytes: own.allocated,
                },
                exclusive: true,
            }));
        });
    }

    fn sample(&self) -> ThreadSample {
        let now = Stamp::now(self.started);
        let mut owners = self.totals;
        let mut active_child = Stamp::default();
        for frame in self.stack.iter().rev() {
            let elapsed = now.elapsed_since(frame.started);
            let mut children = frame.children;
            children.add(active_child);
            let own = elapsed.elapsed_since(Stamp {
                cpu: children.cpu.or(elapsed.cpu.map(|_| 0)),
                ..children
            });
            owners[frame.owner as usize].merge(OwnerTotals {
                calls: 1,
                self_wall_ns: own.wall,
                self_cpu_ns: own.cpu,
                ..OwnerTotals::default()
            });
            active_child = elapsed;
        }
        ThreadSample {
            owners,
            work: self.work,
        }
    }
}

/// Capture the current recorder for a worker explicitly dispatched by this thread.
/// The worker starts its own stack; time on that thread is never subtracted here.
pub fn current_handle() -> Option<TelemetryHandle> {
    if !recording() {
        return None;
    }
    RECORDING.with_borrow(|recording| recording.as_ref().map(|rec| rec.handle.clone()))
}

struct Attachment(Option<ThreadRecording>, Option<u64>);

impl Drop for Attachment {
    fn drop(&mut self) {
        ALLOCATED.set(self.1);
        ACTIVE.set(self.0.is_some());
        if let Some(rec) = RECORDING.replace(self.0.take()) {
            rec.handle.merge_owners(
                rec.thread,
                rec.totals,
                rec.work,
                rec.hir_lowerings,
                rec.lookup_visibility,
                rec.trace,
            );
        }
    }
}

/// A synchronous, thread-local interval. Drop in lexical nesting order before
/// leaving the attached operation. Self time excludes directly nested owner intervals.
#[must_use]
pub struct OwnerSpan {
    active: Option<NonZeroU64>,
    thread_bound: PhantomData<*mut ()>,
}

struct Frame {
    id: NonZeroU64,
    owner: Owner,
    started: Stamp,
    children: Stamp,
    self_started: Stamp,
}

#[inline]
pub fn span(owner: Owner) -> OwnerSpan {
    OwnerSpan {
        active: if recording() { begin(owner) } else { None },
        thread_bound: PhantomData,
    }
}

#[cold]
#[inline(never)]
fn begin(owner: Owner) -> Option<NonZeroU64> {
    RECORDING.with_borrow_mut(|recording| {
        let rec = recording.as_mut()?;
        let id = NEXT_SPAN.with(|next| {
            let id = next.get();
            next.set(id.wrapping_add(1));
            NonZeroU64::new(id)
        })?;
        let started = Stamp::now(rec.started);
        if rec.collect_trace
            && let Some(parent) = rec.stack.last()
        {
            rec.trace_self(
                parent.owner,
                parent.self_started,
                started,
                rec.stack.len() - 1,
            );
        }
        without_allocation_count(|| {
            rec.stack.push(Frame {
                id,
                owner,
                started,
                children: Stamp::default(),
                self_started: started,
            });
        });
        Some(id)
    })
}

impl Drop for OwnerSpan {
    #[inline]
    fn drop(&mut self) {
        if let Some(active) = self.active {
            finish(active);
        }
    }
}

#[cold]
#[inline(never)]
fn finish(id: NonZeroU64) {
    RECORDING.with_borrow_mut(|recording| {
        let Some(rec) = recording else { return };
        let Some(active) = rec.stack.last() else {
            return;
        };
        if active.id != id {
            return;
        }
        let now = Stamp::now(rec.started);
        let elapsed = now.elapsed_since(active.started);
        let active = rec.stack.pop().expect("observed owner frame");
        if rec.collect_trace {
            rec.trace_self(active.owner, active.self_started, now, rec.stack.len());
            if let Some(parent) = rec.stack.last_mut() {
                parent.self_started = now;
            }
        }
        let children = active.children;
        let own = elapsed.elapsed_since(Stamp {
            cpu: children.cpu.or(elapsed.cpu.map(|_| 0)),
            allocated: children.allocated.or(elapsed.allocated.map(|_| 0)),
            ..children
        });
        if let Some(parent) = rec.stack.last_mut() {
            parent.children.add(elapsed);
        }
        let totals = OwnerTotals {
            calls: 1,
            wall_ns: elapsed.wall,
            self_wall_ns: own.wall,
            cpu_ns: elapsed.cpu,
            self_cpu_ns: own.cpu,
            allocated_bytes: elapsed.allocated,
            self_allocated_bytes: own.allocated,
        };
        rec.totals[active.owner as usize].merge(totals);
        if elapsed.wall >= MIN_WALL_NS && rec.collect_trace && rec.handle.reserve_trace_event() {
            without_allocation_count(|| {
                rec.trace.push(TraceEvent::Slice(TraceSlice {
                    owner: active.owner,
                    thread: rec.thread,
                    depth: rec.stack.len(),
                    started: active.started.wall,
                    totals,
                    exclusive: false,
                }));
            });
        }
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(crate) struct HirLoweringKey {
    file: u32,
    revision: u64,
    template: bool,
}

fn serialize_hir_lowerings<S: serde::Serializer>(
    rows: &BTreeMap<HirLoweringKey, u64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Row {
        #[serde(flatten)]
        key: HirLoweringKey,
        count: u64,
    }
    serializer.collect_seq(rows.iter().map(|(&key, &count)| Row { key, count }))
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct OwnerSummary {
    pub owners: BTreeMap<Owner, OwnerTotals>,
    pub work: BTreeMap<Work, u64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub lookup_visibility: LookupVisibilityTotals,
    #[serde(
        serialize_with = "serialize_hir_lowerings",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub(crate) hir_lowerings: BTreeMap<HirLoweringKey, u64>,
}

impl OwnerSummary {
    pub(crate) fn is_empty(&self) -> bool {
        self.owners.is_empty() && self.work.is_empty()
    }
}
