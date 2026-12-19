//! Compiler session behavior through the built CLI.

#[path = "session/body_directives.rs"]
mod body_directives;
#[path = "support/cli.rs"]
mod cli;
#[path = "session/ctfe_storage.rs"]
mod ctfe_storage;
#[path = "session/expansion_context.rs"]
mod expansion_context;
#[path = "session/generic_calls.rs"]
mod generic_calls;
#[cfg(target_os = "linux")]
#[path = "session/guest_data.rs"]
mod guest_data;
#[path = "session/guest_edit.rs"]
mod guest_edit;
#[path = "session/layout_cycles.rs"]
mod layout_cycles;
#[path = "session/type_resolution.rs"]
mod type_resolution;

fn qualify(name: &str, body: &str, imports: &[(&str, &str)]) {
    cli::run(&cli::program(name, body, imports), &[
        "-j",
        "1",
        "-no_color",
        "-quiet",
    ]);
}

fn reject(name: &str, program: &str, files: &[(&str, &str)], expected: &str) {
    let dir = cli::program(name, program, files);
    let output = cli::command(&dir, &["check", "main.jai", "-j", "1", "-no_color"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && err.contains(expected),
        "{name}: expected {expected:?}, got {}: {err}",
        output.status
    );
}
