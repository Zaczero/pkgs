//! Child-process execution under perf counters or a separate heaptrack pass.

use std::env;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Instant;

use serde_json::{Value, json};

use super::cli::Config;
use super::metadata::{ArtifactIdentity, artifact_identity};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CounterReading {
    pub(crate) value: Option<u64>,
    pub(crate) unit: Option<String>,
    pub(crate) running_time: Option<String>,
    pub(crate) running_percent: Option<f64>,
    pub(crate) unavailable_reason: Option<String>,
}

impl CounterReading {
    fn unavailable(reason: impl Into<String>) -> Self {
        Self {
            value: None,
            unit: None,
            running_time: None,
            running_percent: None,
            unavailable_reason: Some(reason.into()),
        }
    }

    pub(crate) fn to_value(&self, event: &str) -> Value {
        json!({
            "event": event,
            "value": self.value,
            "unit": self.unit.as_deref(),
            "running_time": self.running_time.as_deref(),
            "running_percent": self.running_percent,
            "unavailable_reason": self.unavailable_reason.as_deref(),
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PerfCounters {
    pub(crate) instructions: CounterReading,
    pub(crate) cycles: CounterReading,
}

impl PerfCounters {
    fn not_requested() -> Self {
        let reason = "perf counters were disabled for this pass";
        Self {
            instructions: CounterReading::unavailable(reason),
            cycles: CounterReading::unavailable(reason),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Captured {
    pub(crate) output: Output,
    pub(crate) elapsed_ns: u64,
    pub(crate) counters: PerfCounters,
    pub(crate) instrument_identity: Option<ArtifactIdentity>,
}

pub(crate) fn run_command(
    executable: &Path,
    arguments: &[&str],
    root: &Path,
    layout: &str,
    config: &Config,
    heaptrack_path: Option<&Path>,
) -> Result<Captured, String> {
    if config.use_perf && heaptrack_path.is_some() {
        return Err("--heaptrack is a separate pass and cannot be combined with perf".into());
    }
    let started = Instant::now();
    let mut program = executable.to_owned();
    let mut instrument = None;
    let mut args = arguments
        .iter()
        .map(|argument| (*argument).to_owned())
        .collect::<Vec<_>>();
    if let Some(heaptrack_path) = heaptrack_path {
        let heaptrack = find_program("heaptrack")?
            .ok_or_else(|| "--heaptrack requested but heaptrack is not on PATH".to_owned())?;
        instrument = Some(heaptrack.clone());
        program = heaptrack;
        let mut wrapped = vec![
            "--record-only".to_owned(),
            "-o".to_owned(),
            heaptrack_path.display().to_string(),
            "--".to_owned(),
            executable.display().to_string(),
        ];
        wrapped.append(&mut args);
        args = wrapped;
    }
    let mut command = if config.use_perf {
        let perf = find_program("perf")?
            .ok_or_else(|| "perf requested but perf is not on PATH; use --no-perf".to_owned())?;
        instrument = Some(perf.clone());
        let mut command = Command::new(perf);
        command.args([
            "stat",
            "--no-big-num",
            "-x,",
            "-e",
            "instructions:u,cycles:u",
            "--",
        ]);
        command.arg(&program);
        command.args(&args);
        command
    } else {
        let mut command = Command::new(&program);
        command.args(&args);
        command
    };
    command
        .current_dir(root)
        .env("JAI_BENCH_LAYOUT", layout)
        .env("JAI_BENCH_ENV_PADDING", "x".repeat(config.env_padding));
    let output = command
        .output()
        .map_err(|error| format!("cannot execute {}: {error}", program.display()))?;
    let elapsed_ns = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    let counters = if config.use_perf {
        parse_perf_counters(&output.stderr)
    } else {
        PerfCounters::not_requested()
    };
    let instrument_identity = instrument.as_deref().map(artifact_identity).transpose()?;
    Ok(Captured {
        output,
        elapsed_ns,
        counters,
        instrument_identity,
    })
}

fn parse_perf_counters(stderr: &[u8]) -> PerfCounters {
    let output = String::from_utf8_lossy(stderr);
    PerfCounters {
        instructions: parse_counter(&output, "instructions:u"),
        cycles: parse_counter(&output, "cycles:u"),
    }
}

fn parse_counter(output: &str, event: &str) -> CounterReading {
    let mut matching = output.lines().filter_map(|line| {
        let fields = line.split(',').map(str::trim).collect::<Vec<_>>();
        (fields.len() >= 3 && fields[2] == event).then_some(fields)
    });
    let Some(fields) = matching.next() else {
        return CounterReading::unavailable(format!("perf did not report {event}"));
    };
    if matching.next().is_some() {
        return CounterReading::unavailable(format!("perf reported {event} more than once"));
    }

    if fields.len() < 5 {
        return CounterReading::unavailable(format!(
            "perf reported {event} without running-time validity fields"
        ));
    }
    let value = fields[0].parse::<u64>().ok();
    let running_time = fields[3]
        .parse::<f64>()
        .ok()
        .filter(|time| time.is_finite() && *time > 0.0)
        .map(|_| fields[3].to_owned());
    let running_percent = fields[4]
        .trim_end_matches('%')
        .parse::<f64>()
        .ok()
        .filter(|percent| percent.is_finite() && *percent > 0.0 && *percent <= 100.0);
    let mut reasons = Vec::new();
    if value.is_none() {
        reasons.push(format!("counter value was unavailable: {}", fields[0]));
    }
    if running_time.is_none() {
        reasons.push(format!(
            "perf running time was unavailable or zero: {}",
            fields[3]
        ));
    }
    if running_percent.is_none() {
        reasons.push(format!(
            "perf running percentage was unavailable or invalid: {}",
            fields[4]
        ));
    }

    let valid = reasons.is_empty();
    CounterReading {
        value: valid.then_some(value).flatten(),
        unit: (!fields[1].is_empty()).then(|| fields[1].to_owned()),
        running_time,
        running_percent,
        unavailable_reason: (!valid).then(|| reasons.join("; ")),
    }
}

pub(crate) fn require_heaptrack_capture(path: &Path) -> Result<(), String> {
    let capture = PathBuf::from(format!("{}.zst", path.display()));
    if file_is_regular(&capture)? {
        Ok(())
    } else {
        Err(format!(
            "heaptrack completed without creating {}",
            capture.display()
        ))
    }
}

fn find_program(name: &str) -> Result<Option<PathBuf>, String> {
    for path in env::var_os("PATH")
        .into_iter()
        .flat_map(|path| env::split_paths(&path).collect::<Vec<_>>())
        .map(|path| path.join(name))
    {
        if file_is_regular(&path)? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

fn file_is_regular(path: &Path) -> Result<bool, String> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("cannot inspect {}: {error}", path.display())),
    }
}

#[cfg(test)]
#[path = "../../tests/release_controls/measure.rs"]
mod tests;
