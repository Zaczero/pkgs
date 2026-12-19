//! The shared collector, its handles, and the phase and subprocess tokens that close on drop.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::milestone::{Milestone, MilestoneName, ThreadSample};
use crate::process_memory::sample_process_memory;
use crate::trace::{EVENT_LIMIT, TraceEvent, write_trace};
use crate::{
    Metric, Owner, OwnerSummary, OwnerTotals, Phase, PhaseRecord, RunLabels, SourceRecord,
    SubprocessRecord, TelemetryConfig, TelemetryIdentity, TelemetryMode, TelemetryOutputMode,
    TelemetrySnapshot, Work,
};

#[derive(Clone)]
pub struct TelemetryHandle {
    state: Arc<Mutex<State>>,
    trace_count: Arc<AtomicUsize>,
    timings_only: bool,
}

impl std::fmt::Debug for TelemetryHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("TelemetryHandle(..)")
    }
}

struct State {
    instrumented: bool,
    started: Option<Instant>,
    collect_allocations: bool,
    collect_trace: bool,
    next_thread: u32,
    worker_samples: BTreeMap<u32, ThreadSample>,
    seals: BTreeSet<Arc<MilestoneName>>,
    milestones: Vec<Milestone>,
    trace: Vec<TraceEvent>,
    owners: OwnerSummary,
    collect_process_memory: bool,
    identity: TelemetryIdentity,
    labels: RunLabels,
    metrics: BTreeMap<Metric, u64>,
    sources: BTreeMap<String, SourceRecord>,
    timing_totals: BTreeMap<&'static str, (u64, u128)>,
    phases: Vec<PhaseRecord>,
    subprocesses: Vec<SubprocessRecord>,
}

#[derive(Clone, Debug)]
pub struct Telemetry {
    handle: TelemetryHandle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PhaseId(Measurement);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Measurement {
    Record(usize),
    Timing(&'static str, Instant),
}

pub struct PhaseToken {
    handle: TelemetryHandle,
    id: PhaseId,
    finished: bool,
}

impl std::fmt::Debug for PhaseToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_tuple("PhaseToken").field(&self.id).finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubprocessId(Measurement);

pub struct SubprocessToken {
    handle: TelemetryHandle,
    id: SubprocessId,
    finished: bool,
}

impl std::fmt::Debug for SubprocessToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("SubprocessToken")
            .field(&self.id)
            .finish()
    }
}

impl Telemetry {
    pub fn new(config: TelemetryConfig) -> Self {
        let instrumented = config.mode.enabled();
        let state = State {
            instrumented,
            started: instrumented.then(Instant::now),
            collect_allocations: config.collect_allocations,
            collect_trace: config.collect_trace,
            next_thread: 0,
            worker_samples: BTreeMap::new(),
            seals: BTreeSet::new(),
            milestones: Vec::new(),
            trace: Vec::new(),
            owners: OwnerSummary::default(),
            collect_process_memory: instrumented && config.collect_process_memory,
            identity: TelemetryIdentity::default(),
            labels: config.labels,
            metrics: BTreeMap::new(),
            sources: BTreeMap::new(),
            timing_totals: BTreeMap::new(),
            phases: Vec::new(),
            subprocesses: Vec::new(),
        };
        Self {
            handle: TelemetryHandle {
                state: Arc::new(Mutex::new(state)),
                trace_count: Arc::default(),
                timings_only: config.mode == TelemetryMode::Timings,
            },
        }
    }

    pub fn disabled() -> Self {
        Self::new(TelemetryConfig::disabled())
    }

    pub fn enabled(config: TelemetryConfig) -> Self {
        Self::new(TelemetryConfig {
            mode: TelemetryMode::Snapshot,
            ..config
        })
    }

    /// Monotonic zero for every recorded timestamp, absent when disabled.
    pub fn epoch(&self) -> Option<Instant> {
        self.handle.state.lock().ok()?.started
    }

    pub fn is_enabled(&self) -> bool {
        self.handle.is_enabled()
    }

    pub fn handle(&self) -> Option<TelemetryHandle> {
        self.is_enabled().then(|| self.handle.clone())
    }

    pub fn set_identity(&self, identity: TelemetryIdentity) {
        self.handle.set_identity(identity);
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        self.handle.snapshot()
    }

    /// Counts and cumulative nanoseconds, populated in timings-only mode.
    pub fn timing_totals(&self) -> BTreeMap<&'static str, (u64, u128)> {
        self.handle
            .state
            .lock()
            .expect("telemetry state lock")
            .timing_totals
            .clone()
    }

    /// Write the retained timeline after all attached compiler threads have settled.
    pub fn write_trace<W: Write>(&self, writer: W) -> io::Result<()> {
        let trace = self
            .handle
            .state
            .lock()
            .map_err(|_| io::Error::other("telemetry state lock"))?
            .trace
            .clone();
        let dropped = self
            .handle
            .trace_count
            .load(Relaxed)
            .saturating_sub(EVENT_LIMIT);
        write_trace(writer, trace, dropped)
    }

    pub fn write_json<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        self.emit(TelemetryOutputMode::Json, writer)
    }

    pub fn emit<W: Write>(&self, mode: TelemetryOutputMode, writer: &mut W) -> io::Result<()> {
        match mode {
            TelemetryOutputMode::Json => self.snapshot().write_json(writer),
        }
    }
}

impl TelemetryHandle {
    /// Whether this recorder needs per-event metadata (including link input sizes).
    pub fn collects_details(&self) -> bool {
        !self.timings_only
    }

    fn finish_measurement(&self, measurement: Measurement) -> Option<usize> {
        match measurement {
            Measurement::Record(index) => Some(index),
            Measurement::Timing(name, start) => {
                let ns = start.elapsed().as_nanos();
                let mut state = self.state.lock().ok()?;
                let (count, time) = state.timing_totals.entry(name).or_default();
                *count += 1;
                *time += ns;
                None
            },
        }
    }

    pub(crate) fn same_recorder(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub(crate) fn owner_settings(&self) -> Option<(Instant, bool, u32, bool)> {
        let mut state = self.state.lock().ok()?;
        if self.timings_only {
            return None;
        }
        let started = state.started?;
        let thread = state.next_thread;
        state.next_thread = thread.checked_add(1)?;
        Some((
            started,
            state.collect_allocations,
            thread,
            state.collect_trace,
        ))
    }

    pub(crate) fn checkpoint_thread(&self, thread: u32, sample: ThreadSample) {
        if let Ok(mut state) = self.state.lock() {
            state.worker_samples.insert(thread, sample);
        }
    }

    pub(crate) fn milestone(
        &self,
        name: MilestoneName<&str>,
        thread: u32,
        sample: impl FnOnce() -> ThreadSample,
    ) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let name = Arc::new(name.into_owned());
        if matches!(
            *name,
            MilestoneName::FileSeal { .. } | MilestoneName::ModuleSeal { .. }
        ) && !state.seals.insert(Arc::clone(&name))
        {
            return;
        }
        let mut point = Milestone {
            name,
            owners: BTreeMap::new(),
            work: BTreeMap::new(),
            metrics: state.metrics.clone(),
        };
        for (&owner, &total) in &state.owners.owners {
            point.owners.entry(owner).or_default().add(total);
        }
        point
            .work
            .extend(state.owners.work.iter().filter(|&(_, &count)| count != 0));
        for (&other, checkpoint) in &state.worker_samples {
            if other != thread {
                checkpoint.add_to(&mut point);
            }
        }
        sample().add_to(&mut point);
        state.milestones.push(point);
    }

    pub(crate) fn reserve_trace_event(&self) -> bool {
        self.trace_count.fetch_add(1, Relaxed) < EVENT_LIMIT
    }

    pub(crate) fn merge_owners(
        &self,
        thread: u32,
        totals: [OwnerTotals; Owner::ALL.len()],
        work: [u64; Work::ALL.len()],
        hir_lowerings: BTreeMap<crate::owner::HirLoweringKey, u64>,
        lookup_visibility: crate::owner::LookupVisibilityTotals,
        trace: Vec<TraceEvent>,
    ) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.worker_samples.remove(&thread);
        state.trace.extend(trace);
        for (key, count) in hir_lowerings {
            *state.owners.hir_lowerings.entry(key).or_default() += count;
        }
        for (caller, routes) in lookup_visibility {
            let target = state.owners.lookup_visibility.entry(caller).or_default();
            for (route, work) in routes {
                target.entry(route).or_default().merge(work);
            }
        }
        for (&owner, totals) in Owner::ALL.iter().zip(totals) {
            if totals.calls != 0 {
                state.owners.owners.entry(owner).or_default().merge(totals);
            }
        }
        for (&work, count) in Work::ALL.iter().zip(work) {
            let total = state.owners.work.entry(work).or_default();
            *total = total.saturating_add(count);
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.instrumented)
            .unwrap_or(false)
    }

    pub fn set_identity(&self, identity: TelemetryIdentity) {
        if let Ok(mut state) = self.state.lock() {
            state.identity = identity;
        }
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        let Ok(state) = self.state.lock() else {
            return TelemetrySnapshot {
                instrumented: false,
                owners: OwnerSummary::default(),
                milestones: Vec::new(),
                identity: TelemetryIdentity::default(),
                labels: RunLabels::default(),
                metrics: BTreeMap::new(),
                sources: Vec::new(),
                phases: Vec::new(),
                subprocesses: Vec::new(),
            };
        };
        TelemetrySnapshot {
            instrumented: state.instrumented,
            owners: state.owners.clone(),
            milestones: state.milestones.clone(),
            identity: state.identity.clone(),
            labels: state.labels,
            metrics: state.metrics.clone(),
            sources: state.sources.values().cloned().collect(),
            phases: state.phases.clone(),
            subprocesses: state.subprocesses.clone(),
        }
    }

    pub fn begin_phase(&self, phase: Phase) -> PhaseToken {
        if self.timings_only {
            return PhaseToken {
                handle: self.clone(),
                id: PhaseId(Measurement::Timing(phase.as_str(), Instant::now())),
                finished: false,
            };
        }
        crate::owner::milestone_for(self, MilestoneName::CompilerPhase {
            phase: phase.as_str(),
        });
        let id = {
            let mut state = self.state.lock().expect("telemetry state lock");
            let id = PhaseId(Measurement::Record(state.phases.len()));
            let sequence = state.phases.len() as u64;
            let start_ns = timestamp(&state).unwrap_or(0);
            state.phases.push(PhaseRecord {
                sequence,
                phase,
                start_ns,
                end_ns: start_ns,
                metrics: BTreeMap::new(),
                memory: None,
            });
            id
        };
        PhaseToken {
            handle: self.clone(),
            id,
            finished: false,
        }
    }

    pub fn begin_subprocess(&self, identity: impl std::fmt::Display) -> SubprocessToken {
        if self.timings_only {
            return SubprocessToken {
                handle: self.clone(),
                id: SubprocessId(Measurement::Timing("link", Instant::now())),
                finished: false,
            };
        }
        let id = {
            let mut state = self.state.lock().expect("telemetry state lock");
            let sequence = state.subprocesses.len();
            let id = SubprocessId(Measurement::Record(sequence));
            let now = timestamp(&state).unwrap_or(0);
            state.subprocesses.push(SubprocessRecord {
                sequence: sequence as u64,
                identity: identity.to_string(),
                start_ns: now,
                end_ns: now,
                duration_ns: 0,
                status: None,
                input_bytes: None,
                output_bytes: None,
            });
            id
        };
        SubprocessToken {
            handle: self.clone(),
            id,
            finished: false,
        }
    }

    pub fn add_metric(&self, metric: Metric, amount: u64) {
        if let Ok(mut state) = self.state.lock() {
            *state.metrics.entry(metric).or_default() += amount;
        }
    }

    pub fn record_source_visit(&self, path: &str, provenance: &str, bytes: u64) {
        if let Ok(mut state) = self.state.lock() {
            *state.metrics.entry(Metric::SourceVisits).or_default() += 1;
            if !state.sources.contains_key(path) {
                *state.metrics.entry(Metric::SourceFiles).or_default() += 1;
                *state.metrics.entry(Metric::SourceBytes).or_default() += bytes;
                state.sources.insert(path.to_owned(), SourceRecord {
                    path: path.to_owned(),
                    provenance: provenance.to_owned(),
                    bytes,
                    visits: 0,
                });
            }
            let source = state
                .sources
                .get_mut(path)
                .expect("source record was inserted");
            source.visits += 1;
        }
    }

    pub fn add_phase_metric(&self, id: PhaseId, metric: Metric, amount: u64) {
        if let Measurement::Record(index) = id.0
            && let Ok(mut state) = self.state.lock()
            && let Some(phase) = state.phases.get_mut(index)
        {
            *phase.metrics.entry(metric).or_default() += amount;
            *state.metrics.entry(metric).or_default() += amount;
        }
    }

    fn set_phase_metric(&self, id: PhaseId, metric: Metric, value: u64) {
        if let Measurement::Record(index) = id.0
            && let Ok(mut state) = self.state.lock()
            && let Some(phase) = state.phases.get_mut(index)
        {
            phase.metrics.insert(metric, value);
        }
    }

    fn finish_phase(&self, id: PhaseId) {
        let Some(index) = self.finish_measurement(id.0) else {
            return;
        };
        let (collect_memory, end_ns) = {
            let Ok(state) = self.state.lock() else {
                return;
            };
            (state.collect_process_memory, timestamp(&state).unwrap_or(0))
        };
        let memory = collect_memory.then(sample_process_memory).flatten();
        if let Ok(mut state) = self.state.lock()
            && let Some(phase) = state.phases.get_mut(index)
        {
            phase.end_ns = end_ns.max(phase.start_ns);
            phase.memory = memory;
        }
    }

    fn finish_subprocess(
        &self,
        id: SubprocessId,
        status: Option<i32>,
        input_bytes: Option<u64>,
        output_bytes: Option<u64>,
    ) {
        let Some(index) = self.finish_measurement(id.0) else {
            return;
        };
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let end_ns = timestamp(&state).unwrap_or(0);
        if let Some(record) = state.subprocesses.get_mut(index) {
            record.end_ns = end_ns.max(record.start_ns);
            record.duration_ns = record.end_ns.saturating_sub(record.start_ns);
            record.status = status;
            record.input_bytes = input_bytes;
            record.output_bytes = output_bytes;
            *state.metrics.entry(Metric::Subprocesses).or_default() += 1;
            if let Some(bytes) = input_bytes {
                *state
                    .metrics
                    .entry(Metric::SubprocessInputBytes)
                    .or_default() += bytes;
            }
            if let Some(bytes) = output_bytes {
                *state
                    .metrics
                    .entry(Metric::SubprocessOutputBytes)
                    .or_default() += bytes;
            }
        }
    }
}

impl PhaseToken {
    pub fn id(&self) -> PhaseId {
        self.id
    }

    pub fn add_metric(&self, metric: Metric, amount: u64) {
        self.handle.add_phase_metric(self.id, metric, amount);
    }

    pub fn set_metric(&self, metric: Metric, value: u64) {
        self.handle.set_phase_metric(self.id, metric, value);
    }

    pub fn finish(mut self) {
        if !self.finished {
            self.handle.finish_phase(self.id);
            self.finished = true;
        }
    }
}

impl Drop for PhaseToken {
    fn drop(&mut self) {
        if !self.finished {
            self.handle.finish_phase(self.id);
        }
    }
}

impl SubprocessToken {
    pub fn finish(
        mut self,
        status: Option<i32>,
        input_bytes: Option<u64>,
        output_bytes: Option<u64>,
    ) {
        if !self.finished {
            self.handle
                .finish_subprocess(self.id, status, input_bytes, output_bytes);
            self.finished = true;
        }
    }
}

impl Drop for SubprocessToken {
    fn drop(&mut self) {
        if !self.finished {
            self.handle.finish_subprocess(self.id, None, None, None);
        }
    }
}

fn timestamp(state: &State) -> Option<u64> {
    state
        .started
        .map(|started| started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64)
}
