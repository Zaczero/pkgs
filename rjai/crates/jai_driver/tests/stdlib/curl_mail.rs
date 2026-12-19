//! Public Linux clients using the real host libcurl and isolated loopback peers.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::os::unix::fs::symlink;
use std::process::Command;

use jai_test_support::TestRoot;

use super::{checked, checked_stdout, desktop_link};

fn exercise(name: &str, client: &str) {
    let scratch = TestRoot::new(name);
    let (jai, modules) = desktop_link::toolchain();
    let lib = checked_stdout(Command::new("pkg-config").args(["--variable=libdir", "libcurl"]));
    // Avoid interpolating host paths into Jai source on non-FHS hosts.
    symlink(lib.trim(), scratch.join("provider")).unwrap();
    let link = r#"
#import "Compiler";
#run {
    options := get_build_options();
    options.additional_linker_arguments = string.["-Lprovider"];
    set_build_options(options);
}
"#;
    fs::write(scratch.join("main.jai"), format!("{link}{client}")).unwrap();
    checked(
        Command::new("timeout")
            .current_dir(&scratch)
            .arg("120")
            .arg(jai)
            .env("JAI_MODULES_DIR", modules)
            .env("LD_LIBRARY_PATH", lib.trim())
            .args(["build", "main.jai", "-j", "1", "-o", "client"]),
    );
    checked(Command::new("timeout").current_dir(&scratch).args([
        "30",
        "python3",
        "-I",
        "-c",
        include_str!("loopback.py"),
        name,
    ]));
}

#[test]
fn curl_http_callback_and_status() {
    exercise("curl", include_str!("curl.jai"));
}

#[test]
fn mail_envelope_mime_and_required_starttls() {
    exercise("mail", include_str!("mail.jai"));
}
