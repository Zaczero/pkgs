#![forbid(unsafe_code)]
#![allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
#![expect(
    dead_code,
    reason = "the benchmark entry point is compiled separately from these helper tests"
)]

#[path = "../../benches/release/cli.rs"]
mod cli;
#[path = "../../benches/release/measure.rs"]
mod measure;
#[path = "../../benches/release/metadata.rs"]
mod metadata;
#[path = "../../benches/release/run.rs"]
mod run;
#[path = "../../benches/release/shared.rs"]
mod shared;
#[path = "../../benches/release/workload.rs"]
mod workload;

use shared::{BENCHMARK_NAME, BENCHMARK_SCHEMA, display_output, repository_root};
