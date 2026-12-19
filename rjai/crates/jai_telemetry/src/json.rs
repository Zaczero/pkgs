use std::collections::BTreeMap;
use std::io;

use serde::Serialize;
use serde_json::ser::{CharEscape, CompactFormatter, Formatter};

use crate::{
    Metric, OwnerSummary, PhaseRecord, RunLabels, SourceRecord, SubprocessRecord,
    TelemetryIdentity, TelemetrySnapshot,
};

pub const SCHEMA: &str = "jai.compiler.telemetry.v1";

#[derive(Serialize)]
struct SnapshotV1<'a> {
    schema: &'static str,
    #[serde(skip_serializing_if = "<[crate::Milestone]>::is_empty")]
    milestones: &'a [crate::Milestone],
    instrumented: bool,
    identity: &'a TelemetryIdentity,
    labels: RunLabels,
    metrics: &'a BTreeMap<Metric, u64>,
    sources: &'a [SourceRecord],
    phases: &'a [PhaseRecord],
    subprocesses: &'a [SubprocessRecord],
    #[serde(skip_serializing_if = "OwnerSummary::is_empty")]
    owner_summary: &'a OwnerSummary,
}

pub(crate) fn write_json_snapshot(
    snapshot: &TelemetrySnapshot,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut output = Vec::new();
    {
        let mut serializer =
            serde_json::Serializer::with_formatter(&mut output, CompatibilityFormatter);
        SnapshotV1 {
            schema: SCHEMA,
            milestones: &snapshot.milestones,
            instrumented: snapshot.instrumented,
            identity: &snapshot.identity,
            labels: snapshot.labels,
            metrics: &snapshot.metrics,
            sources: &snapshot.sources,
            phases: &snapshot.phases,
            subprocesses: &snapshot.subprocesses,
            owner_summary: &snapshot.owners,
        }
        .serialize(&mut serializer)?;
    }
    Ok(output)
}

struct CompatibilityFormatter;

impl Formatter for CompatibilityFormatter {
    fn write_string_fragment<W>(&mut self, writer: &mut W, fragment: &str) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        let mut start = 0;
        for (index, character) in fragment.char_indices() {
            if character.is_control() {
                writer.write_all(&fragment.as_bytes()[start..index])?;
                write!(writer, "\\u{:04x}", character as u32)?;
                start = index + character.len_utf8();
            }
        }
        writer.write_all(&fragment.as_bytes()[start..])
    }

    fn write_char_escape<W>(&mut self, writer: &mut W, character: CharEscape) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        match character {
            CharEscape::Backspace => writer.write_all(br"\u0008"),
            CharEscape::FormFeed => writer.write_all(br"\u000c"),
            CharEscape::AsciiControl(byte) => write!(writer, "\\u{:04x}", byte),
            other => CompactFormatter.write_char_escape(writer, other),
        }
    }
}
