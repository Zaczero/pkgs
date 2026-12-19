#![forbid(unsafe_code)]

#[path = "src/build_metadata.rs"]
mod build_metadata;

use std::time::{SystemTime, UNIX_EPOCH};

fn main() {
    println!("cargo::rerun-if-changed=src/build_metadata.rs");
    println!("cargo::rerun-if-env-changed=SOURCE_DATE_EPOCH");

    println!("cargo::rerun-if-changed=../../VERSION");
    let version = include_str!("../../VERSION").trim_end();
    let mut parts = version.split('.').map(|s| s.parse::<u32>().unwrap());
    let (Some(major), Some(minor), Some(micro), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        panic!("expected major.minor.micro in VERSION");
    };
    assert_eq!(version, format!("{major}.{minor}.{micro}"));
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(
        out.join("version.rs"),
        format!("({major}, {minor}, {micro})"),
    )
    .unwrap();

    let source_date_epoch = std::env::var_os("SOURCE_DATE_EPOCH");
    // A development build may retain the date of its last jai_base build.
    // Reproducible assembly supplies SOURCE_DATE_EPOCH.
    let build_date = build_metadata::build_date(source_date_epoch.as_deref(), || {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| {
                format!(
                    "system clock is before the Unix epoch; set SOURCE_DATE_EPOCH to an explicit Unix timestamp: {error}"
                )
            })?;
        i64::try_from(elapsed.as_secs())
            .map_err(|_| {
                "system clock exceeds the supported Unix timestamp range; set SOURCE_DATE_EPOCH to an explicit Unix timestamp".to_owned()
            })
    })
    .unwrap_or_else(|error| {
        eprintln!("error: {error}");
        std::process::exit(1);
    });

    println!("cargo::rustc-env=RJAI_BUILD_DATE_UTC={build_date}");
}
