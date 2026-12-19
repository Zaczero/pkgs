//! Command-line parsing for the compiler benchmark.

use std::path::PathBuf;

use super::workload::Workload;

#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub(crate) workloads: Vec<Workload>,
    pub(crate) layouts: Vec<String>,
    pub(crate) repeat: usize,
    pub(crate) env_padding: usize,
    pub(crate) use_perf: bool,
    pub(crate) use_heaptrack: bool,
    pub(crate) compiler_executable: Option<PathBuf>,
    pub(crate) output_dir: PathBuf,
    pub(crate) one_run: bool,
}

pub(crate) fn parse_args(arguments: Vec<String>) -> Result<Config, String> {
    let mut workloads = Vec::new();
    let mut layouts = vec!["short".to_owned()];
    let mut repeat = 1;
    let mut env_padding = 0;
    let mut use_perf = true;
    let mut use_heaptrack = false;
    let mut compiler_executable = None;
    let mut output_dir = default_output_dir();
    let mut one_run = false;
    let mut index = 0;
    while index < arguments.len() {
        let argument = arguments[index].as_str();
        match argument {
            "--help" | "-h" => {
                println!("usage: cargo bench --bench release -- [OPTIONS]");
                println!("  --one-run [WORKLOAD]              run each selected workload once");
                println!("  --workload WORKLOAD               select a workload; repeatable");
                println!("  --repeat N                        repeat each selected workload");
                println!("  --layouts short,long              vary path layout; repeatable");
                println!("  --env-padding BYTES               pad worker environments");
                println!(
                    "  --heaptrack                       collect external allocation evidence"
                );
                println!(
                    "  --no-perf                         omit perf counters (required with --heaptrack)"
                );
                println!(
                    "  --compiler PATH                   compiler executable to measure (required)"
                );
                println!("  --output-dir PATH                 write raw JSONL records under PATH");
                std::process::exit(0);
            },
            "--one-run" => {
                one_run = true;
                if let Some(next) = arguments.get(index + 1)
                    && !next.starts_with('-')
                {
                    workloads.push(parse_workload(next)?);
                    index += 1;
                }
            },
            "--workload" => {
                let value = next_argument(&arguments, &mut index, argument)?;
                workloads.push(parse_workload(value)?);
            },
            "--repeat" => {
                let value = next_argument(&arguments, &mut index, argument)?;
                repeat = value
                    .parse()
                    .map_err(|_| format!("invalid repeat count `{value}`"))?;
            },
            "--layouts" => {
                let value = next_argument(&arguments, &mut index, argument)?;
                layouts = value
                    .split(',')
                    .filter(|layout| !layout.is_empty())
                    .map(str::to_owned)
                    .collect();
                if layouts.is_empty() {
                    return Err("--layouts must contain at least one layout".into());
                }
                if layouts
                    .iter()
                    .any(|layout| !matches!(layout.as_str(), "short" | "long"))
                {
                    return Err("layouts must be `short` or `long`".into());
                }
            },
            "--env-padding" => {
                let value = next_argument(&arguments, &mut index, argument)?;
                env_padding = value
                    .parse()
                    .map_err(|_| format!("invalid environment padding `{value}`"))?;
            },
            "--heaptrack" => use_heaptrack = true,
            "--no-perf" => use_perf = false,
            "--compiler" => {
                compiler_executable = Some(PathBuf::from(next_argument(
                    &arguments, &mut index, argument,
                )?));
            },
            "--output-dir" => {
                output_dir = PathBuf::from(next_argument(&arguments, &mut index, argument)?);
            },
            value if value == "--bench" || value == "--nocapture" => {},
            value => return Err(format!("unknown argument `{value}`")),
        }
        index += 1;
    }
    if workloads.is_empty() {
        workloads.extend(Workload::ALL);
    } else {
        workloads.sort_by_key(|workload| {
            Workload::ALL
                .iter()
                .position(|candidate| candidate == workload)
        });
        workloads.dedup();
    }
    if compiler_executable.is_none() {
        return Err(
            "benchmark requires --compiler PATH; sibling compiler discovery is disabled".into(),
        );
    }
    if use_perf && use_heaptrack {
        return Err("--heaptrack is a separate pass; use it with --no-perf".into());
    }
    Ok(Config {
        workloads,
        layouts,
        repeat,
        env_padding,
        use_perf,
        use_heaptrack,
        compiler_executable,
        output_dir,
        one_run,
    })
}

fn next_argument<'a>(
    arguments: &'a [String],
    index: &mut usize,
    option: &str,
) -> Result<&'a str, String> {
    *index += 1;
    arguments
        .get(*index)
        .map(String::as_str)
        .ok_or_else(|| format!("{option} requires a value"))
}

fn parse_workload(value: &str) -> Result<Workload, String> {
    Workload::parse(value).ok_or_else(|| {
        format!(
            "unknown workload `{value}`; expected declaration_check_small, declaration_check_large, basic_check, generic_conditional_word_after_branch, llvm_hello_build, or startup_version"
        )
    })
}

fn default_output_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/jai-release-benchmarks")
}

#[cfg(test)]
#[path = "../../tests/release_controls/cli.rs"]
mod tests;
