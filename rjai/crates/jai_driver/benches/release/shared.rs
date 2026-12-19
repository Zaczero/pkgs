use std::path::PathBuf;
use std::process::Output;

pub(crate) const BENCHMARK_SCHEMA: &str = "jai.compiler.benchmark.v1";
pub(crate) const BENCHMARK_NAME: &str = "jai.release.compiler";

pub(crate) fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."))
}

pub(crate) fn display_output(output: &Output) -> String {
    format!(
        "status={}, stdout={:?}, stderr={:?}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}
