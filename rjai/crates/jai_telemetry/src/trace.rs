//! Bounded Chrome Trace Event export. Only completed synchronous spans are emitted.

use std::io::{self, Write};

use serde::Serialize;

use crate::{Owner, OwnerTotals};

// Keep the timeline useful on a large command without proportional memory.
// Short intervals still contribute in full to the summary.
pub(crate) const MIN_WALL_NS: u64 = 20_000;
pub(crate) const EVENT_LIMIT: usize = 200_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TraceSlice {
    pub(crate) owner: Owner,
    pub(crate) thread: u32,
    pub(crate) depth: usize,
    pub(crate) started: u64,
    pub(crate) totals: OwnerTotals,
    pub(crate) exclusive: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    HeaderSuspended,
    OriginalInitializerReused,
    ValueEffectReused,
    UnitOutputJoinRefused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InstantEvent {
    pub(crate) event: Event,
    pub(crate) thread: u32,
    pub(crate) timestamp: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TraceEvent {
    Slice(TraceSlice),
    Instant(InstantEvent),
}

impl TraceEvent {
    fn order(self) -> (u64, u32, usize) {
        match self {
            Self::Slice(event) => (event.started, event.thread, event.depth),
            Self::Instant(event) => (event.timestamp, event.thread, usize::MAX),
        }
    }
}

#[derive(Serialize)]
struct Slice {
    name: Owner,
    cat: &'static str,
    ph: &'static str,
    pid: u32,
    tid: u64,
    ts: f64,
    dur: f64,
    args: OwnerTotals,
}

#[derive(Serialize)]
struct Instant {
    name: Event,
    cat: &'static str,
    ph: &'static str,
    s: &'static str,
    pid: u32,
    tid: u64,
    ts: f64,
}

pub(crate) fn write_trace<W: Write>(
    mut out: W,
    mut events: Vec<TraceEvent>,
    dropped: usize,
) -> io::Result<()> {
    events.sort_unstable_by_key(|event| event.order());
    let pid = std::process::id();
    out.write_all(b"{\"traceEvents\":[")?;
    for (index, event) in events.into_iter().enumerate() {
        if index != 0 {
            out.write_all(b",\n")?;
        }
        match event {
            TraceEvent::Slice(slice) => serde_json::to_writer(&mut out, &Slice {
                name: slice.owner,
                cat: if slice.exclusive {
                    "compiler_owner_self"
                } else {
                    "compiler_owner"
                },
                ph: "X",
                pid,
                tid: u64::from(slice.thread) * 2 + u64::from(slice.exclusive),
                ts: slice.started as f64 / 1000.0,
                dur: slice.totals.wall_ns as f64 / 1000.0,
                args: slice.totals,
            })?,
            TraceEvent::Instant(event) => serde_json::to_writer(&mut out, &Instant {
                name: event.event,
                cat: "compiler_event",
                ph: "i",
                s: "t",
                pid,
                tid: u64::from(event.thread) * 2,
                ts: event.timestamp as f64 / 1000.0,
            })?,
        }
    }
    writeln!(
        out,
        "],\"otherData\":{{\"dropped_events\":{dropped},\"minimum_span_ns\":{MIN_WALL_NS}}}}}"
    )
}
