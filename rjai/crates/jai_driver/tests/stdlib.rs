//! Stock library and native provider compatibility through the shipped driver.

#[path = "support/cli.rs"]
mod cli;
#[path = "support/desktop_link.rs"]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod desktop_link;

#[path = "stdlib/basic_and_time.rs"]
mod basic_and_time;
#[path = "stdlib/codecs_text.rs"]
mod codecs_text;
#[path = "stdlib/containers.rs"]
mod containers;
#[path = "stdlib/curl_mail.rs"]
mod curl_mail;
#[path = "stdlib/desktop_bindings.rs"]
mod desktop_bindings;
#[path = "stdlib/desktop_core_gl.rs"]
mod desktop_core_gl;
#[path = "stdlib/desktop_simp_getrect.rs"]
mod desktop_simp_getrect;
#[path = "stdlib/executable_formats_module.rs"]
mod executable_formats_module;
#[path = "stdlib/iprof_bindings_gen.rs"]
mod iprof_bindings_gen;
#[path = "stdlib/jai_lexer_module.rs"]
mod jai_lexer_module;
#[path = "stdlib/math_bits_cli.rs"]
mod math_bits_cli;
#[path = "stdlib/meow_hash_module.rs"]
mod meow_hash_module;
#[path = "stdlib/os_concurrency.rs"]
mod os_concurrency;
#[path = "stdlib/ownership.rs"]
mod ownership;
#[path = "stdlib/stdlib_compat.rs"]
mod stdlib_compat;

#[cfg(target_os = "linux")]
use std::process::{Command, Output};

#[cfg(target_os = "linux")]
fn checked(command: &mut Command) -> Output {
    let out = command
        .output()
        .unwrap_or_else(|e| panic!("{command:?}: {e}"));
    assert!(
        out.status.success(),
        "{command:?}: {}\n{}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

#[cfg(target_os = "linux")]
fn checked_stdout(command: &mut Command) -> String {
    String::from_utf8(checked(command).stdout).unwrap()
}
