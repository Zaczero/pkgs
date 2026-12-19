#[cfg(not(test))]
use std::ffi::OsString;
#[cfg(not(test))]
use std::path::Path;
#[cfg(not(test))]
use std::process::Command;

#[cfg(not(test))]
use jai_module_libraries::STB_ARCHIVE_ARGUMENTS;

pub fn require_stock_environment(cflags: &str, ldflags: &str) -> Result<(), String> {
    if !cflags.is_empty() || !ldflags.is_empty() {
        let mut configured = Vec::new();
        if !cflags.is_empty() {
            configured.push("CFLAGS");
        }
        if !ldflags.is_empty() {
            configured.push("LDFLAGS");
        }
        return Err(format!(
            "STB provider recipes use fixed compile/link flags and do not apply {}; unset those variables before requesting an STB provider; no native tools were run",
            configured.join(" and ")
        ));
    }
    Ok(())
}

#[cfg(not(test))]
pub fn build(
    cc: &Path,
    ar: &Path,
    vendor: &Path,
    output: &Path,
    name: &str,
    source: &Path,
    archive: &Path,
    shared: Option<&Path>,
    abi: jai_module_libraries::ProviderAbi,
    compile_arguments: &[String],
    guest_include: &Path,
) -> Result<(), String> {
    std::fs::create_dir_all(output).map_err(|error| {
        format!(
            "cannot create provider output directory {}: {error}",
            output.display()
        )
    })?;
    let object = output.join(format!("{name}.o"));
    let bindings = [
        ("<vendor-stb>", vendor),
        ("<guest-include>", guest_include),
        ("<provider-object>", object.as_path()),
        ("<wrapper-source>", source),
        ("<provider-archive>", archive),
    ];
    run(
        crate::provider_tools::compiler_command(cc, abi).args(expand(compile_arguments, &bindings)),
        cc,
        &format!("compile {name}"),
    )?;
    run(
        Command::new(ar).args(expand(&STB_ARCHIVE_ARGUMENTS, &bindings)),
        ar,
        &format!("archive {name}"),
    )?;
    if let Some(shared) = shared {
        // ELF wrappers may add rpaths by suffix. Windows and Darwin need the
        // published filename for their export directory and install name.
        let neutral = output.join(format!("lib{name}.shared"));
        let elf = shared.extension().is_some_and(|ext| ext == "so");
        let link_path = if elf { &neutral } else { shared };
        let mut exports = OsString::from("/DEF:");
        exports.push(source.with_file_name("windows").join(format!("{name}.def")));
        let mut install_name = OsString::from("@rpath/");
        install_name.push(shared.file_name().expect("provider filename"));
        let link_bindings = [
            ("<provider-object>", object.as_path()),
            ("<provider-shared-object>", link_path),
            ("<provider-exports>", Path::new(&exports)),
            ("<provider-install-name>", Path::new(&install_name)),
        ];
        run(
            crate::provider_tools::compiler_command(cc, abi)
                .args(expand(abi.stb_shared_arguments(), &link_bindings)),
            cc,
            &format!("link shared {name}"),
        )?;
        if elf {
            std::fs::rename(&neutral, shared)
                .map_err(|error| format!("failed to publish {}: {error}", shared.display()))?;
        }
    }
    Ok(())
}

/// Substitute each recipe placeholder with its concrete path.
#[cfg(not(test))]
fn expand<S: AsRef<str>>(template: &[S], bindings: &[(&str, &Path)]) -> Vec<OsString> {
    template
        .iter()
        .map(|argument| {
            bindings
                .iter()
                .find(|(placeholder, _)| *placeholder == argument.as_ref())
                .map_or_else(
                    || OsString::from(argument.as_ref()),
                    |(_, path)| path.into(),
                )
        })
        .collect()
}

#[cfg(not(test))]
fn run(command: &mut Command, tool: &Path, operation: &str) -> Result<(), String> {
    let status = command
        .status()
        .map_err(|error| format!("failed to spawn {} to {operation}: {error}", tool.display()))?;
    if !status.success() {
        return Err(format!("{} failed to {operation}", tool.display()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stock_stb_recipe_rejects_unapplied_native_flags() {
        assert!(require_stock_environment("", "").is_ok());
        assert!(require_stock_environment("-fPIC", "").is_err());
        assert!(require_stock_environment("", "-Wl,--as-needed").is_err());
    }

    #[test]
    fn windows_export_tables_match_the_hosted_jai_declarations() {
        macro_rules! check {
            ($name:literal) => {{
                let module = include_str!(concat!("../../../modules/", $name, "/module.jai"));
                let exports = include_str!(concat!("windows/", $name, ".def"));
                let mut expected = String::from("EXPORTS\n");
                for declaration in module.split(';') {
                    let data = declaration.contains("#elsewhere ");
                    if data || declaration.contains("#foreign ") {
                        let (prefix, _) = declaration.split_once(':').unwrap();
                        let symbol = prefix.split_whitespace().last().unwrap();
                        expected.push_str("    ");
                        expected.push_str(symbol);
                        if data {
                            expected.push_str(" DATA");
                        }
                        expected.push('\n');
                    }
                }
                assert_eq!(exports.replace("\r\n", "\n"), expected, "{}", $name);
            }};
        }
        check!("stb_image");
        check!("stb_image_write");
        check!("stb_image_resize");
        check!("stb_vorbis");
    }
}
