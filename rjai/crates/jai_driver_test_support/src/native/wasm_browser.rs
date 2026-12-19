//! Headless-browser execution of the memory64 host-import contract.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use super::run_command_builder_with_timeout;

pub fn run_wasm_in_chromium(module: &Path, root: &Path) -> Result<Output, String> {
    let chromium = std::env::var_os("JAI_WASM_CHROMIUM")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("chromium"));
    let bytes = std::fs::read(module).map_err(|error| error.to_string())?;
    let module_bytes = bytes
        .iter()
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let page = include_str!("wasm_browser.html")
        .replace("{{MODULE_BYTES}}", &module_bytes)
        .replace("{{HOST_JS}}", include_str!("wasm_browser.js"));
    let page_path = root.join("wasm-browser.html");
    std::fs::write(&page_path, page).map_err(|error| error.to_string())?;
    let mut command = Command::new(&chromium);
    command
        .args([
            "--headless",
            "--disable-gpu",
            "--disable-background-networking",
            "--no-first-run",
            "--dump-dom",
        ])
        .arg(format!(
            "--user-data-dir={}",
            root.join("chromium-profile").display()
        ))
        .arg(&page_path);
    let output =
        run_command_builder_with_timeout(&mut command, Duration::from_secs(20), "wasm-browser")
            .map_err(|error| {
                format!(
                    "memory64 browser host {} could not start: {error}. Install a current \
             Chromium and set JAI_WASM_CHROMIUM to its executable",
                    chromium.display()
                )
            })?;
    if !output.status.success() {
        return Err(format!(
            "Chromium could not load the wasm64 page: {}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(output)
}
