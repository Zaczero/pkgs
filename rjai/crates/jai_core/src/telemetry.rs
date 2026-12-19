//! Worker-local counters plus opt-in spans sharing the coordinator's clock epoch.

use std::io::{self, Write};
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Counter {
    FilesParsed,
    BytesLexed,
    DeclsIndexed,
    BodiesDemanded,
    BodiesChecked,
    BodiesBlocked,
    TypesInterned,
    ConstsInterned,
    ComptimeRuns,
    JirInsts,
}

impl Counter {
    pub const COUNT: usize = Self::JirInsts as usize + 1;
}

macro_rules! phases {
    ($($phase:ident => $name:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u8)]
        pub enum Phase { $($phase),+ }

        impl Phase {
            const ALL: &[Self] = &[$(Self::$phase),+];

            pub const fn name(self) -> &'static str {
                match self { $(Self::$phase => $name),+ }
            }
        }
    };
}

phases! {
    Parse => "parse", Index => "index", Check => "check", Comptime => "comptime",
    Lower => "lower", Codegen => "codegen", Link => "link", Wait => "wait",
    ComptimeVm => "comptime_vm",
}

/// Trace worker ID reserved for phases run by the coordinator.
pub const COORDINATOR_WORKER: u8 = u8::MAX;

/// A timed complete event. Timestamps are nanoseconds from a shared monotonic
/// origin; `entity_id` and `flags` are optional phase-local annotations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct PhaseSpan {
    pub phase: Phase,
    pub worker: u8,
    pub flags: u16,
    pub entity_id: u32,
    pub start_ns: u64,
    pub end_ns: u64,
}

const _: () = assert!(size_of::<PhaseSpan>() == 24);

/// How much phase timing detail to retain for this invocation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TimingMode {
    #[default]
    Off,
    Totals,
    Trace,
}

impl From<bool> for TimingMode {
    fn from(trace: bool) -> Self {
        if trace { Self::Trace } else { Self::Off }
    }
}

/// Cumulative worker times for a single invocation, including native phases.
#[derive(Default)]
pub struct TimingTotals(Vec<(&'static str, u64, u128)>);

impl TimingTotals {
    pub fn add(&mut self, phase: &'static str, count: u64, ns: u128) {
        if count == 0 {
            return;
        }
        if let Some((_, n, total)) = self.0.iter_mut().find(|row| row.0 == phase) {
            *n += count;
            *total += ns;
        } else {
            self.0.push((phase, count, ns));
        }
    }

    pub fn add_workers(&mut self, workers: &[WorkerTelemetry]) {
        for worker in workers {
            for (phase, (count, ns)) in Phase::ALL.iter().zip(worker.totals) {
                self.add(phase.name(), count, ns);
            }
        }
    }

    pub fn write(mut self, mut out: impl Write) -> io::Result<()> {
        // Independent of worker scheduling and whether tracing was requested.
        self.0.sort_unstable_by_key(|&(name, ..)| {
            (
                name == Phase::Link.name(),
                Phase::ALL
                    .iter()
                    .position(|p| p.name() == name)
                    .unwrap_or(usize::MAX),
                name,
            )
        });
        writeln!(
            out,
            "{:<16} {:>9} {:>16}",
            "Phase", "Count", "Worker time (µs)"
        )?;
        for (name, count, ns) in self.0 {
            writeln!(
                out,
                "{name:<16} {count:>9} {:>12}.{:03}",
                ns / 1000,
                ns % 1000
            )?;
        }
        Ok(())
    }
}

/// Live on one worker. Disabled tracing neither reads a clock nor allocates.
/// Counters are independent of tracing and require no cross-worker atomics.
pub struct WorkerTelemetry {
    mode: TimingMode,
    totals: [(u64, u128); Phase::ALL.len()],
    counters: [u64; Counter::COUNT],
    spans: Vec<PhaseSpan>,
}

impl WorkerTelemetry {
    pub fn new(mode: impl Into<TimingMode>) -> Self {
        Self {
            mode: mode.into(),
            totals: [(0, 0); Phase::ALL.len()],
            counters: [0; Counter::COUNT],
            spans: Vec::new(),
        }
    }

    #[inline]
    pub fn add(&mut self, counter: Counter, value: u64) {
        self.counters[counter as usize] = self.counters[counter as usize].wrapping_add(value);
    }

    pub fn count(&self, counter: Counter) -> u64 {
        self.counters[counter as usize]
    }

    /// Obtain a timestamp only when phase timing is enabled. All workers contributing
    /// to one report must use the same `epoch`.
    #[inline]
    pub fn timestamp(&self, epoch: Instant) -> Option<u64> {
        (self.mode != TimingMode::Off)
            .then(|| u64::try_from(epoch.elapsed().as_nanos()).unwrap_or(u64::MAX))
    }

    /// Accumulate an observation without retaining a trace event. Use this for
    /// nested measurements that must not also contribute to task-span profiles.
    #[inline]
    pub fn record_total(&mut self, phase: Phase, count: u64, ns: u128) {
        if self.mode != TimingMode::Off {
            let (total_count, total_ns) = &mut self.totals[phase as usize];
            *total_count += count;
            *total_ns += ns;
        }
    }

    #[inline]
    pub fn record(&mut self, span: PhaseSpan) {
        if self.mode != TimingMode::Off {
            assert!(span.end_ns >= span.start_ns, "reversed trace span");
            self.record_total(span.phase, 1, u128::from(span.end_ns - span.start_ns));
            if self.mode == TimingMode::Trace {
                self.spans.push(span);
            }
        }
    }

    pub fn spans(&self) -> &[PhaseSpan] {
        &self.spans
    }

    /// Write cumulative worker time per phase (not elapsed wall time).
    pub fn write_timings(workers: &[Self], out: impl Write) -> io::Result<()> {
        let mut totals = TimingTotals::default();
        totals.add_workers(workers);
        totals.write(out)
    }

    /// Write complete events using Chrome Trace's fractional microsecond units.
    pub fn write_perfetto_json<'a>(
        workers: &'a [Self],
        mut out: impl Write,
        label: impl Fn(&'a PhaseSpan) -> &'a str,
    ) -> io::Result<()> {
        out.write_all(b"{\"traceEvents\":[")?;
        for (index, span) in workers.iter().flat_map(Self::spans).enumerate() {
            if index != 0 {
                out.write_all(b",")?;
            }
            let start = span.start_ns;
            let duration = span.end_ns - start;
            write!(
                out,
                "{{\"name\":\"{}\",\"ph\":\"X\",\"pid\":1,\"tid\":{},\"ts\":{}.{:03},\"dur\":{}.{:03},\"args\":{{\"entity\":{},\"flags\":{},\"label\":",
                span.phase.name(),
                span.worker,
                start / 1000,
                start % 1000,
                duration / 1000,
                duration % 1000,
                span.entity_id,
                span.flags
            )?;
            serde_json::to_writer(&mut out, label(span))?;
            out.write_all(b"}}")?;
        }
        out.write_all(b"]}")
    }
}

impl Default for WorkerTelemetry {
    fn default() -> Self {
        Self::new(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_trace_is_empty_and_enabled_trace_writes_complete_events() {
        let span = PhaseSpan {
            phase: Phase::Check,
            worker: 3,
            flags: 2,
            entity_id: 17,
            start_ns: 1500,
            end_ns: 3125,
        };
        let mut disabled = WorkerTelemetry::default();
        disabled.record(span);
        assert!(disabled.timestamp(Instant::now()).is_none());
        assert_eq!(disabled.spans.capacity(), 0);
        let mut aggregate = WorkerTelemetry::new(TimingMode::Totals);
        aggregate.record(span);
        assert_eq!(aggregate.spans.capacity(), 0);
        let mut aggregate_table = Vec::new();
        WorkerTelemetry::write_timings(&[aggregate], &mut aggregate_table).unwrap();
        let mut enabled = WorkerTelemetry::new(true);
        enabled.add(Counter::BodiesChecked, 1);
        enabled.record(span);
        assert_eq!(enabled.count(Counter::BodiesChecked), 1);
        let mut trace = Vec::new();
        let mut timings = Vec::new();
        let workers = [disabled, enabled];
        WorkerTelemetry::write_perfetto_json(&workers, &mut trace, |_| r#"say "hi""#).unwrap();
        assert_eq!(
            str::from_utf8(&trace).unwrap(),
            r#"{"traceEvents":[{"name":"check","ph":"X","pid":1,"tid":3,"ts":1.500,"dur":1.625,"args":{"entity":17,"flags":2,"label":"say \"hi\""}}]}"#
        );
        WorkerTelemetry::write_timings(&workers, &mut timings).unwrap();
        assert_eq!(aggregate_table, timings);
        assert!(
            str::from_utf8(&timings)
                .unwrap()
                .lines()
                .nth(1)
                .unwrap()
                .ends_with("1.625")
        );
    }
}
