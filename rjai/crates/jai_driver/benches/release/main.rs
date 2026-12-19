#![forbid(unsafe_code)]

mod cli;
mod measure;
mod metadata;
mod run;
mod shared;
mod workload;

use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cli::parse_args;
use metadata::run_metadata;
use run::run_one;
use shared::{BENCHMARK_NAME, BENCHMARK_SCHEMA, display_output, repository_root};

fn main() {
    match real_main() {
        Ok(()) => {},
        Err(error) => {
            eprintln!("release benchmark: {error}");
            std::process::exit(1);
        },
    }
}

fn real_main() -> Result<(), String> {
    let config = parse_args(env::args().skip(1).collect())?;
    if config.one_run && config.workloads.is_empty() {
        return Err("--one-run selected no workloads".into());
    }
    if config.repeat == 0 {
        return Err("--repeat must be positive".into());
    }
    fs::create_dir_all(&config.output_dir)
        .map_err(|error| format!("cannot create {}: {error}", config.output_dir.display()))?;
    let raw_path = unique_file_path(&config.output_dir, "release", "jsonl")?;
    let mut raw = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&raw_path)
        .map_err(|error| format!("cannot create {}: {error}", raw_path.display()))?;

    let metadata = run_metadata(&config)?;
    let mut sequence = 0_u64;
    for repeat in 0..config.repeat {
        for layout in &config.layouts {
            for workload in &config.workloads {
                let record = run_one(
                    *workload, layout, repeat, sequence, &config, &metadata, &raw_path,
                )?;
                sequence += 1;
                let line = serde_json::to_string(&record)
                    .map_err(|error| format!("cannot serialize benchmark record: {error}"))?;
                raw.write_all(line.as_bytes())
                    .and_then(|()| raw.write_all(b"\n"))
                    .map_err(|error| format!("cannot write {}: {error}", raw_path.display()))?;
                println!("{line}");
            }
        }
    }
    raw.flush()
        .map_err(|error| format!("cannot flush {}: {error}", raw_path.display()))?;
    eprintln!("raw_records={}", raw_path.display());
    Ok(())
}

fn unique_file_path(parent: &Path, stem: &str, extension: &str) -> Result<PathBuf, String> {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos();
    for attempt in 0..32 {
        let path = parent.join(format!(
            "{stem}-{}-{nonce}-{attempt}.{extension}",
            std::process::id()
        ));
        if !path
            .try_exists()
            .map_err(|error| format!("cannot inspect {}: {error}", path.display()))?
        {
            return Ok(path);
        }
    }
    Err(format!(
        "could not allocate a unique file in {}",
        parent.display()
    ))
}
