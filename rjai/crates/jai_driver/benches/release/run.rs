//! One measured run: an isolated workspace, a measured child process, and the record it yields.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{env, fs};

use serde_json::{Value, json};

use super::cli::Config;
use super::measure::{Captured, require_heaptrack_capture, run_command};
use super::metadata::{
    ArtifactIdentity, RunMetadata, artifact_identity, require_matching_executable_identity,
};
use super::workload::Workload;
use super::{BENCHMARK_NAME, BENCHMARK_SCHEMA, display_output};

pub(crate) fn run_one(
    workload: Workload,
    layout: &str,
    repeat: usize,
    sequence: u64,
    config: &Config,
    metadata: &RunMetadata,
    raw_path: &Path,
) -> Result<Value, String> {
    let root = unique_root(workload, layout)?;
    let heaptrack_path = config.use_heaptrack.then(|| {
        let run_stem = raw_path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or("release");
        raw_path.with_file_name(format!("{run_stem}-{sequence}-{}.heaptrack", workload.id()))
    });
    let result = (|| {
        let identity = metadata
            .compiler_identity
            .as_ref()
            .ok_or("missing --compiler PATH")?;
        let executable = compiler_executable(config, identity)?;
        let (arguments, source) = match workload {
            Workload::Startup => (vec!["--version"], vec![]),
            _ => {
                let source = workload.source();
                fs::write(root.join("main.jai"), &source).map_err(|e| e.to_string())?;
                let args = if workload.requires_llvm() {
                    vec![
                        "build",
                        "main.jai",
                        "-o",
                        "program",
                        "--trace",
                        "trace.json",
                    ]
                } else {
                    vec![
                        "check",
                        "main.jai",
                        "--trace",
                        "trace.json",
                        "--diagnostics-jsonl-v1",
                    ]
                };
                (args, source)
            },
        };
        let captured = run_command(
            &executable,
            &arguments,
            &root,
            layout,
            config,
            heaptrack_path.as_deref(),
        )?;
        if !captured.output.status.success() {
            return Err(format!(
                "{} failed: {}",
                workload.id(),
                display_output(&captured.output)
            ));
        }
        if let Some(path) = heaptrack_path.as_deref() {
            require_heaptrack_capture(path)?;
        }
        let mut generated = unavailable_artifact("this workload does not produce a native program");
        let mut linker = unavailable_artifact("this workload does not invoke a linker");
        let stdout = &captured.output.stdout;
        let (useful, telemetry) = if workload == Workload::Startup {
            if !String::from_utf8_lossy(stdout)
                .lines()
                .any(|line| line == jai_base::compiler_version_label())
            {
                return Err(format!(
                    "unexpected --version: {}",
                    display_output(&captured.output)
                ));
            }
            (
                json!({"kind":"version", "stdout":String::from_utf8_lossy(stdout), "exit_code":0}),
                json!({"status":"not_instrumented", "reason":"version does not compile source"}),
            )
        } else {
            let trace: Value = serde_json::from_slice(
                &fs::read(root.join("trace.json")).map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?;
            let events = trace["traceEvents"]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or("compiler produced no trace events")?;
            let useful = if workload.requires_llvm() {
                let tool = events
                    .iter()
                    .find(|e| e["name"] == "link" && e["args"]["status"] == 0)
                    .and_then(|e| e["args"]["tool"].as_str())
                    .ok_or("missing successful linker subprocess")?;
                linker = identified_artifact(Path::new(tool))?;
                let output = root.join("program");
                let bytes = fs::read(&output).map_err(|e| e.to_string())?;
                if !bytes.starts_with(b"\x7fELF") {
                    return Err("compiler did not produce an ELF program".into());
                }
                let run = std::process::Command::new(&output)
                    .current_dir(&root)
                    .output()
                    .map_err(|e| e.to_string())?;
                let expected = if workload == Workload::LlvmHello {
                    "Hello, Sailor!\n"
                } else {
                    ""
                };
                if !run.status.success() || run.stdout != expected.as_bytes() {
                    return Err(format!(
                        "unexpected native result: {}",
                        display_output(&run)
                    ));
                }
                generated = identified_artifact(&output)?;
                json!({"kind":"elf_runtime", "stdout":expected,"exit_code":0,"artifact_bytes":bytes.len()})
            } else {
                if !stdout.is_empty() {
                    return Err(format!(
                        "unexpected diagnostics: {}",
                        display_output(&captured.output)
                    ));
                }
                json!({"kind":"diagnostics", "error_count":0, "source_bytes":source.len(), "source_lines":source.iter().filter(|&&b| b==b'\n').count()})
            };
            (useful, trace)
        };
        let mut record = json!({"schema":BENCHMARK_SCHEMA, "benchmark":BENCHMARK_NAME, "workload":workload.id(), "elapsed_ns":elapsed_value(&captured, config), "useful":useful,"telemetry":telemetry,"observed_artifacts": {"generated_program":generated,"linker":linker,"llvm_library":unavailable_artifact("the CLI trace does not identify a loaded LLVM library")},"measurement":measurement_value(&captured, config)});
        add_record_metadata(
            &mut record,
            metadata,
            workload,
            layout,
            repeat,
            sequence,
            heaptrack_path.as_deref(),
        );
        Ok(record)
    })();
    finish_root(root, result)
}

fn finish_root(root: PathBuf, result: Result<Value, String>) -> Result<Value, String> {
    let cleanup = fs::remove_dir_all(&root);
    if let Err(error) = cleanup
        && result.is_ok()
    {
        return Err(format!(
            "cannot remove benchmark workspace {}: {error}",
            root.display()
        ));
    }
    result
}

fn elapsed_value(captured: &Captured, config: &Config) -> Value {
    if config.use_heaptrack {
        Value::Null
    } else {
        json!(captured.elapsed_ns)
    }
}

fn measurement_value(captured: &Captured, config: &Config) -> Value {
    let pass = if config.use_heaptrack {
        "allocation_profile"
    } else if config.use_perf {
        "perf_counters"
    } else {
        "walltime"
    };
    let instruction_counter = &captured.counters.instructions;
    let instrument_tool = captured
        .instrument_identity
        .as_ref()
        .map_or(Value::Null, ArtifactIdentity::to_value);
    json!({
        "pass": pass,
        "elapsed_ns": elapsed_value(captured, config),
        "elapsed_unavailable_reason": if config.use_heaptrack {
            Some("heaptrack instruments the measured process")
        } else {
            None
        },
        "retired_instructions": instruction_counter.value,
        "instructions_primary": true,
        "counter": if instruction_counter.value.is_some() {
            "perf_stat_instructions_u"
        } else {
            "unavailable"
        },
        "counters": {
            "instructions": captured.counters.instructions.to_value("instructions:u"),
            "cycles": captured.counters.cycles.to_value("cycles:u"),
        },
        "instrument_tool": instrument_tool,
        "instrument_tool_reason": if captured.instrument_identity.is_none() {
            Some("no external instrument was requested")
        } else {
            None
        },
        "perf_requested": config.use_perf,
    })
}

fn add_record_metadata(
    record: &mut Value,
    metadata: &RunMetadata,
    workload: Workload,
    layout: &str,
    repeat: usize,
    sequence: u64,
    heaptrack_path: Option<&Path>,
) {
    let object = record
        .as_object_mut()
        .expect("benchmark record is an object");
    object.insert("name".into(), Value::String(workload.name(layout)));
    object.insert("layout".into(), Value::String(layout.to_owned()));
    object.insert("run_index".into(), json!(sequence));
    object.insert("repeat_index".into(), json!(repeat));
    object.insert("metadata".into(), Value::Object(metadata.values.clone()));
    object.insert(
        "allocation".into(),
        json!({
            "method": "heaptrack",
            "pass": if heaptrack_path.is_some() { "allocation_profile" } else { "not_run" },
            "status": if heaptrack_path.is_some() { "requested" } else { "not_requested" },
            "raw_path": heaptrack_path.map(|path| format!("{}.zst", path.display())),
        }),
    );
}

fn compiler_executable(
    config: &Config,
    recorded_identity: &ArtifactIdentity,
) -> Result<PathBuf, String> {
    let selected = config.compiler_executable.as_deref().ok_or_else(|| {
        "benchmark requires an explicit --compiler PATH; sibling discovery is disabled".to_owned()
    })?;
    let actual_identity = artifact_identity(selected)?;
    require_matching_executable_identity(recorded_identity, &actual_identity)?;
    Ok(recorded_identity.path.clone())
}

fn unavailable_artifact(reason: &str) -> Value {
    json!({ "identity": null, "reason": reason })
}

fn identified_artifact(path: &Path) -> Result<Value, String> {
    Ok(json!({
        "identity": artifact_identity(path)?.to_value(),
        "reason": null,
    }))
}

fn unique_root(workload: Workload, layout: &str) -> Result<PathBuf, String> {
    let parent = env::temp_dir().join("jai-release-benchmark-workspaces");
    fs::create_dir_all(&parent)
        .map_err(|error| format!("cannot create {}: {error}", parent.display()))?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos();
    for attempt in 0..32 {
        let name = format!(
            "{}-{layout}-{nonce}-{}-{attempt}",
            workload.id(),
            std::process::id()
        );
        let base = parent.join(name);
        let root = if layout == "long" {
            base.join(format!("path-padding-{}", "x".repeat(80)))
                .join("nested")
                .join("workspace")
        } else {
            base
        };
        if root
            .try_exists()
            .map_err(|error| format!("cannot inspect {}: {error}", root.display()))?
        {
            continue;
        }
        fs::create_dir_all(&root)
            .map_err(|error| format!("cannot create {}: {error}", root.display()))?;
        return Ok(root);
    }
    Err("could not allocate a unique benchmark workspace".into())
}
