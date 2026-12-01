//! Session-local monotonic event counts. The worker never calls an application provider.
use std::sync::atomic::{AtomicU64, Ordering};

/// The same definition selects the native slot, the instrument created at resource open,
/// and the bounded attribute emitted when the application drains a physical session.
macro_rules! instruments {
    ($($name:literal, $unit:literal, $attribute:literal, $description:literal => {$($variant:ident: $label:literal),+};)+) => {
        #[derive(Clone, Copy)]
        pub(crate) enum Event { $($($variant,)+)+ }
        const SERIES: &[(&str, &str)] = &[$($(($name, $label),)+)+];
        pub(crate) const INSTRUMENTS: &[(&str, &str, &str, &str)] = &[$(($name, $unit, $attribute, $description),)+];
    };
}
instruments! {
    "gres.wire.bytes", "By", "network.io.direction", "PostgreSQL protocol bytes transferred on session transports." => { Received: "receive", Sent: "transmit" };
    "gres.wire.rows", "{row}", "", "DataRow headers received on query and stream execution paths." => { Row: "" };
    "gres.statement_cache.events", "{event}", "gres.cache.event", "Tracked preparation lookup and removal events." => { StatementHit: "hit", StatementMiss: "miss", StatementStale: "stale", StatementEvicted: "eviction", StatementBypass: "bypass" };
    "gres.type_cache.lookups", "{lookup}", "gres.cache.result", "Type and record-layout OID lookups across catalog requests." => { TypeHit: "hit", TypeMiss: "miss" };
    "gres.transaction.completions", "{transaction}", "gres.transaction.outcome", "Dispatched managed transaction finishes, after any late receipt." => { Committed: "committed", RolledBack: "rolled_back", Unknown: "unknown" };
    "gres.cancel.requests", "{request}", "gres.cancel.outcome", "Out-of-band cancellation exchanges; delivery does not establish a query outcome." => { CancelDelivered: "delivered", CancelError: "error", CancelTimeout: "timeout" };
}

#[derive(Default)]
pub(crate) struct Counters([AtomicU64; SERIES.len()]);
impl Counters {
    pub(crate) fn add(&self, event: Event, n: u64) {
        self.0
            .get(event as usize)
            .expect("slot generated with event")
            .fetch_add(n, Ordering::Relaxed);
    }
    /// A simultaneous worker increment is reported in this drain or the next, never both.
    pub(crate) fn take(&self) -> Vec<(&'static str, &'static str, u64)> {
        self.0
            .iter()
            .zip(SERIES)
            .filter_map(|(slot, &(name, label))| {
                if slot.load(Ordering::Relaxed) == 0 {
                    return None;
                }
                let n = slot.swap(0, Ordering::Relaxed);
                (n != 0).then_some((name, label, n))
            })
            .collect()
    }
}
