use std::collections::BTreeMap;
use std::io::{self, Write};

use serde::Serialize;

use crate::json::write_json_snapshot;
use crate::{Metric, OwnerSummary, Phase, RunLabels, TelemetryIdentity};

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SourceRecord {
    pub path: String,
    pub provenance: String,
    pub bytes: u64,
    pub visits: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MemoryMarker {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pss_bytes: Option<u64>,
    pub synchronized: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PhaseRecord {
    pub sequence: u64,
    pub phase: Phase,
    pub start_ns: u64,
    pub end_ns: u64,
    pub metrics: BTreeMap<Metric, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<MemoryMarker>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SubprocessRecord {
    pub sequence: u64,
    pub identity: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub duration_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelemetrySnapshot {
    pub instrumented: bool,
    pub owners: OwnerSummary,
    pub milestones: Vec<crate::Milestone>,
    pub identity: TelemetryIdentity,
    pub labels: RunLabels,
    pub metrics: BTreeMap<Metric, u64>,
    pub sources: Vec<SourceRecord>,
    pub phases: Vec<PhaseRecord>,
    pub subprocesses: Vec<SubprocessRecord>,
}

impl TelemetrySnapshot {
    pub fn metric(&self, metric: Metric) -> Option<u64> {
        self.metrics.get(&metric).copied()
    }

    pub fn phase_metrics(&self, phase: Phase) -> impl Iterator<Item = &PhaseRecord> {
        self.phases
            .iter()
            .filter(move |record| record.phase == phase)
    }

    pub fn write_json<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        let output = write_json_snapshot(self)
            .map_err(|_| io::Error::other("telemetry JSON formatting failed"))?;
        writer.write_all(&output)
    }
}
