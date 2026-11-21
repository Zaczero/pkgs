//! Recognize the native controls of the ordinary project and fleet environment.
//! Only the sealed recipe is passed to native subprocesses; unrelated caller
//! environment remains available to Cargo, Rust and other commands.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;
use std::{env, fs};

/// Verify the final Cargo context against the same declaration read before mbx.
pub(super) fn verify(declaration: &Path, shell_out: Option<&Path>) -> Option<()> {
    let controls = fs::read_to_string(declaration.join("native-controls")).ok()?;
    let rules: Vec<_> = controls
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    let fleet = fs::read_to_string(declaration.join("fleet-defaults")).ok()?;
    let shell = fs::read_to_string(declaration.join("shell-defaults")).ok()?;
    let mut defaults = BTreeMap::new();
    for row in fleet.lines() {
        let (name, value) = row.split_once('\t')?;
        defaults.insert(name, std::borrow::Cow::Borrowed(value));
    }
    let fleet_loader = defaults.get("NIX_LD_LIBRARY_PATH")?.clone();
    let mode = env::var_os("IN_NIX_SHELL");
    if let Some(mode) = &mode {
        if mode != "pure" && mode != "impure" {
            return None;
        }
        let out = shell_out?;
        if env::var_os("out").as_deref() != Some(out.as_os_str())
            || env::var_os("GOMETRY_NATIVE_SHELL_OUT").as_deref() != Some(out.as_os_str())
            || out.parent()? != Path::new("/nix/store")
        {
            return None;
        }
        let seed = out.file_name()?.to_str()?.get(..10)?;
        for row in shell.lines() {
            let (name, value) = row.split_once('\t')?;
            defaults.insert(
                name,
                std::borrow::Cow::Owned(match name {
                    "NIX_CFLAGS_COMPILE" => value.replace("@GOMETRY_SHELL_SEED@", seed),
                    "NIX_LDFLAGS" => value.replace("@GOMETRY_SHELL_OUT@", out.to_str()?),
                    _ => value.to_owned(),
                }),
            );
        }
    } else if shell_out.is_some() {
        return None;
    }
    for (name, value) in env::vars_os() {
        let name = name.to_str()?;
        // PATH is private to native subprocesses; CMake's installed dispatch
        // and Cargo's implicit loader prefix are independently checked.
        if matches!(
            name,
            "PATH" | "HOST_PATH" | "CMAKE" | "LD_LIBRARY_PATH" | "LANG" | "LC_CTYPE"
        ) {
            continue;
        }
        // The project shell prepends its pins to the exact NixOS nix-ld default.
        if name == "NIX_LD_LIBRARY_PATH"
            && mode.is_some()
            && value == format!("{}:{fleet_loader}", defaults.get(name)?).as_str()
        {
            continue;
        }
        if rules.iter().any(|rule| match rule.split_at_checked(1) {
            Some(("=", key)) => name == key,
            Some(("+", prefix)) => name.starts_with(prefix),
            _ => false,
        }) && defaults
            .get(name)
            .map(|value| OsString::from(value.as_ref()))
            .as_ref()
            != Some(&value)
        {
            return None;
        }
    }
    match env::var("LC_CTYPE").or_else(|_| env::var("LANG")) {
        Ok(value) if !matches!(value.as_str(), "C" | "C.UTF-8" | "C.utf8" | "en_US.UTF-8") => None,
        _ => Some(()),
    }
}
