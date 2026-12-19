//! Invocation-owned diagnostic stream and combined frontend/native observations.
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::fd::AsFd;

use jai_driver::{Telemetry, TelemetryConfig, write_numbered_report_jsonl_v1};
use jai_session::CheckResult;
use serde::Serialize;

use super::{Args, Error};

/// Native errors carry workspace-local file anchors. Bind only the snapshots
/// actually named, while the result from that particular workspace is alive.
/// Already bound records may have a different producer and are left intact.
pub(super) fn bind_native_sources(
    checked: &CheckResult,
    report: &mut jai_driver::DriverDiagnostic,
) {
    if let Some(workspace) = &checked.workspace {
        report
            .workspace_by_group
            .resize(report.report.groups().len(), None);
        for entry in &mut report.workspace_by_group {
            entry.get_or_insert_with(|| workspace.clone());
        }
    }
    let mut captured = jai_base::HashMap::default();
    let report = &mut report.report;
    let mut arena = std::mem::take(&mut report.sources);
    for record in report
        .groups_mut()
        .iter_mut()
        .flat_map(|group| group.records_mut())
    {
        if record.source.is_none()
            && let Some(file) = record.diagnostic.file()
        {
            record.source = *captured
                .entry(file)
                .or_insert_with(|| checked.capture_source(file, &mut arena));
        }
    }
    for group in report.groups_mut() {
        group.add_origins(&arena);
    }
    report.sources = arena;
}

#[derive(Serialize)]
#[serde(untagged)]
enum EventArgs {
    Frontend {
        entity: u32,
        flags: u16,
        label: std::sync::Arc<str>,
    },
    Link {
        tool: String,
        status: Option<i32>,
    },
    Native {},
}

/// Chrome complete events. Only the serialization boundary uses microseconds.
#[derive(Serialize)]
struct Event {
    name: &'static str,
    ph: &'static str,
    pid: u8,
    tid: u16,
    #[serde(serialize_with = "micros")]
    ts: u64,
    #[serde(serialize_with = "micros")]
    dur: u64,
    args: EventArgs,
}

fn micros<S: serde::Serializer>(ns: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_f64(*ns as f64 / 1000.)
}

struct Timings {
    totals: jai_session::TimingTotals,
    top: Option<Vec<u8>>,
}

pub(super) struct Reports {
    pub(super) claims: Vec<super::Claim>,
    machine: Option<File>,
    next_report: usize,
    pub cwd: std::path::PathBuf,
    errors: usize,
    warnings: usize,
    timings: Option<Box<Timings>>,
    pub telemetry: Option<Telemetry>,
    trace: Option<File>,
    events: Vec<Event>,
}

impl Reports {
    pub fn new(args: &Args) -> Result<Self, Error> {
        // Reserve the protocol descriptor before any compiler code runs. Leave fd 1
        // redirected through process exit: libc may flush a guest's puts at exit.
        let machine = if args.jsonl
            || args.config.dump_deps
            || matches!(args.mode, super::Mode::Inspect(_))
        {
            #[cfg(unix)]
            let saved = {
                let saved = File::from(io::stdout().as_fd().try_clone_to_owned()?);
                rustix::stdio::dup2_stdout(io::stderr())?;
                saved
            };
            #[cfg(windows)]
            let saved = jai_process::windows::reserve_stdout()?;
            Some(saved)
        } else {
            None
        };
        Ok(Self {
            claims: Vec::new(),
            machine,
            next_report: 0,
            cwd: std::env::current_dir()?,
            errors: 0,
            warnings: 0,
            timings: args.timings.map(|mode| {
                Box::new(Timings {
                    totals: Default::default(),
                    top: (mode == super::options::Timings::Top).then(Vec::new),
                })
            }),
            telemetry: match args.config.timing_mode {
                jai_session::TimingMode::Off => None,
                jai_session::TimingMode::Trace if args.trace.is_some() => {
                    Some(Telemetry::new(TelemetryConfig::enabled()))
                },
                _ => Some(Telemetry::new(TelemetryConfig {
                    mode: jai_telemetry::TelemetryMode::Timings,
                    ..Default::default()
                })),
            },
            trace: None,
            events: Vec::new(),
        })
    }

    pub fn write_stdout(&self, bytes: &[u8]) -> io::Result<()> {
        let mut out = self.machine.as_ref().expect("report owns stdout");
        match out.write_all(bytes).and_then(|()| out.flush()) {
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
            other => other,
        }
    }

    fn jsonl(
        &mut self,
        report: jai_base::DiagnosticView<'_>,
        workspaces: &[Option<jai_base::DiagnosticWorkspace>],
    ) -> io::Result<()> {
        let mut out = io::BufWriter::new(
            self.machine
                .as_ref()
                .expect("JSONL mode owns a protocol descriptor"),
        );
        let number = self.next_report;
        self.next_report += 1;
        match write_numbered_report_jsonl_v1(report, number, workspaces, &mut out)
            .and_then(|()| out.flush())
        {
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
            other => other,
        }
    }

    pub fn diagnostics(
        &mut self,
        args: &Args,
        report: jai_base::DiagnosticReport,
        workspaces: &[Option<jai_base::DiagnosticWorkspace>],
    ) -> io::Result<()> {
        let (mut sources, mut groups) = report.into_render_parts();
        super::setup::project_diagnostics(args, &mut sources, &mut groups);
        if !self.claims.is_empty()
            && let Some(group) = groups
                .iter_mut()
                .find(|g| g.primary.diagnostic.severity == jai_base::Severity::Error)
        {
            for claim in &self.claims {
                if claim.publication != super::Publication::Published {
                    continue;
                }
                let message = format!(
                    "{} already published `{}`",
                    super::workspace_label(&claim.workspace),
                    claim.path.display()
                );
                group.related.push(jai_base::DiagnosticReportRecord {
                    diagnostic: jai_base::Diagnostic::new(
                        jai_base::Severity::Note,
                        jai_base::TextRange::new(0, 0),
                        message,
                    ),
                    source: None,
                });
            }
        }
        let report = jai_base::DiagnosticView {
            sources: &sources,
            groups: &groups,
        };
        if args.jsonl {
            return self.jsonl(report, workspaces);
        }
        let mut out = io::stderr().lock();
        let options = if args.msvc_format {
            jai_base::RenderOptions {
                style: jai_base::DiagnosticStyle::Msvc,
                color: false,
            }
        } else {
            for group in report.groups {
                match group.primary.diagnostic.severity {
                    jai_base::Severity::Error => self.errors += 1,
                    jai_base::Severity::Warning => self.warnings += 1,
                    _ => {},
                }
            }
            jai_base::RenderOptions {
                style: jai_base::DiagnosticStyle::Jai,
                color: super::use_color_mode(args.color),
            }
        };
        let relative_to = (!args.absolute_diagnostic_paths).then_some(self.cwd.as_path());
        report.write_human(&mut out, options, workspaces, relative_to)?;
        out.flush()
    }

    pub fn checked(&mut self, args: &Args, report: &CheckResult) -> Result<(), Error> {
        if let Some(timings) = &mut self.timings {
            report.accumulate_timings(&mut timings.totals);
            if let Some(top) = &mut timings.top {
                report.write_top(top)?;
            }
        }
        // A lexical error can end eval before a workspace exists. Do not
        // publish an empty trace or turn the missing clock into a second error.
        if let (Some(path), Some(workspace_epoch)) = (&args.trace, report.trace_epoch) {
            // Workspaces can be created long after native linking for an earlier
            // workspace. Each workspace's local zero belongs on the same
            // invocation clock that already timestamps codegen and link.
            let epoch = self
                .telemetry
                .as_ref()
                .and_then(Telemetry::epoch)
                .ok_or("missing invocation trace epoch")?;
            let offset = workspace_epoch
                .duration_since(epoch)
                .as_nanos()
                .try_into()
                .unwrap_or(u64::MAX);
            if self.trace.is_none() {
                self.trace = Some(
                    OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(path)
                        .map_err(|e| {
                            io::Error::new(e.kind(), format!("{}: {e}", path.display()))
                        })?,
                );
            }
            self.events
                .extend(report.named_phase_spans().map(|(span, label)| Event {
                    name: span.phase.name(),
                    ph: "X",
                    pid: 1,
                    tid: span.worker.into(),
                    ts: span.start_ns.saturating_add(offset),
                    dur: span.end_ns - span.start_ns,
                    args: EventArgs::Frontend {
                        label: label.clone(),
                        entity: span.entity_id,
                        flags: span.flags,
                    },
                }));
        }
        Ok(())
    }

    pub fn finish(self, args: &Args) -> Result<(), Error> {
        if self.errors + self.warnings > 1 {
            let mut counts = Vec::new();
            for (count, noun) in [(self.errors, "error"), (self.warnings, "warning")] {
                if count != 0 {
                    counts.push(format!(
                        "{count} {noun}{}",
                        if count == 1 { "" } else { "s" }
                    ));
                }
            }
            writeln!(io::stderr().lock(), "\n{}", counts.join(", "))?;
        }
        let Some(telemetry) = self.telemetry else {
            return Ok(());
        };
        let mut events = self.events;
        let mut timings = self.timings;
        if args.trace.is_none() {
            if let Some(timings) = &mut timings {
                for (name, (count, ns)) in telemetry.timing_totals() {
                    timings.totals.add(name, count, ns);
                }
            }
        } else {
            let snapshot = telemetry.snapshot();
            let mut observe = |name, start, end, details| {
                let ns = end - start;
                if let Some(timings) = &mut timings {
                    timings.totals.add(name, 1, u128::from(ns));
                }
                events.push(Event {
                    name,
                    ph: "X",
                    pid: 1,
                    tid: 256,
                    ts: start,
                    dur: ns,
                    args: details,
                });
            };
            for p in snapshot.phases {
                observe(p.phase.as_str(), p.start_ns, p.end_ns, EventArgs::Native {});
            }
            for p in snapshot.subprocesses {
                observe("link", p.start_ns, p.end_ns, EventArgs::Link {
                    tool: p.identity,
                    status: p.status,
                });
            }
        }
        if let Some(timings) = timings {
            let mut out = io::stderr().lock();
            timings.totals.write(&mut out)?;
            if let Some(top) = timings.top
                && !top.is_empty()
            {
                out.write_all(&top)?;
                writeln!(out)?;
            }
            if let Some(epoch) = telemetry.epoch() {
                writeln!(
                    out,
                    "Elapsed: {:.3} ms",
                    epoch.elapsed().as_secs_f64() * 1000.
                )?;
            }
        }
        if let Some(file) = self.trace {
            events.sort_by_key(|event| event.ts);
            #[derive(Serialize)]
            struct Trace {
                #[serde(rename = "traceEvents")]
                events: Vec<Event>,
            }
            let mut out = io::BufWriter::new(file);
            serde_json::to_writer(&mut out, &Trace { events })?;
            out.flush()?;
        }
        Ok(())
    }
}
