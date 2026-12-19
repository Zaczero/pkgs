//! Literal Darwin linker arguments relevant to exact names and libSystem.
//! LLD owns diagnostics and response-file expansion; never open @files here.

use std::ffi::OsString;
use std::path::PathBuf;

use crate::LinkError;

#[derive(Default)]
pub(super) struct RawOptions {
    pub(super) library_paths: Vec<PathBuf>,
    pub(super) syslibroots: Vec<PathBuf>,
    pub(super) no_standard_paths: bool,
    pub(super) links_system: bool,
}

impl RawOptions {
    pub(super) fn parse(args: &[OsString]) -> Result<Self, LinkError> {
        let mut options = Self::default();
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            match arg.as_encoded_bytes() {
                b"-Z" => options.no_standard_paths = true,
                b"-lSystem" => options.links_system = true,
                b"-syslibroot" => options.syslibroots.extend(args.next().map(PathBuf::from)),
                b"-L" => options.library_paths.extend(args.next().map(PathBuf::from)),
                [b'-', b'L', joined @ ..] => {
                    options
                        .library_paths
                        .push(jai_base::io::try_path_from_bytes(joined).map_err(|error| {
                            LinkError::Driver {
                                operation: "decode Darwin -L directory",
                                message: error.to_string(),
                            }
                        })?);
                },
                flag => {
                    for _ in 0..other_operands(flag) {
                        let _ = args.next();
                    }
                },
            }
        }
        Ok(options)
    }
}

// Separate operands in lld/MachO/Options.td, including obsolete and ignored
// options. Joined forms (e.g. -Fdir, -lfoo) never consume a following word.
fn other_operands(flag: &[u8]) -> usize {
    match flag {
        b"-rename_section" => 4,
        b"-platform_version" | b"-sectalign" | b"-sectcreate" | b"-sectorder" | b"-segcreate"
        | b"-segprot" => 3,
        b"-add_empty_section"
        | b"-alias"
        | b"-move_to_ro_segment"
        | b"-move_to_rw_segment"
        | b"-rename_segment"
        | b"-section_order"
        | b"-sectobjectsymbols"
        | b"-seg_page_size"
        | b"-segaddr" => 2,
        b"-A"
        | b"-F"
        | b"-O"
        | b"-U"
        | b"-Y"
        | b"-add_ast_path"
        | b"-alias_list"
        | b"-allowable_client"
        | b"-arch"
        | b"-bitcode_process_mode"
        | b"-bitcode_symbol_map"
        | b"-bridgeos_version_min"
        | b"-bundle_loader"
        | b"-cache_path_lto"
        | b"-client_name"
        | b"-commons"
        | b"-compatibility_version"
        | b"-current_version"
        | b"-dependency_info"
        | b"-dirty_data_list"
        | b"-dot"
        | b"-driverkit_version_min"
        | b"-dtrace"
        | b"-dyld_env"
        | b"-dylib_compatibility_version"
        | b"-dylib_current_version"
        | b"-dylib_file"
        | b"-dylib_install_name"
        | b"-dylinker_install_name"
        | b"-e"
        | b"-exported_symbol"
        | b"-exported_symbols_list"
        | b"-exported_symbols_order"
        | b"-filelist"
        | b"-final_output"
        | b"-force_load"
        | b"-force_symbols_not_weak_list"
        | b"-force_symbols_weak_list"
        | b"-framework"
        | b"-headerpad"
        | b"-image_base"
        | b"-init"
        | b"-install_name"
        | b"-interposable_list"
        | b"-ios_simulator_version_min"
        | b"-ios_version_min"
        | b"-iosmac_version_min"
        | b"-iphoneos_version_min"
        | b"-lazy_framework"
        | b"-lazy_library"
        | b"-load_hidden"
        | b"-lto_library"
        | b"-maccatalyst_version_min"
        | b"-macos_version_min"
        | b"-macosx_version_min"
        | b"-map"
        | b"-max_default_common_align"
        | b"-max_relative_cache_size_lto"
        | b"-mcpu"
        | b"-mllvm"
        | b"-multiply_defined"
        | b"-multiply_defined_unused"
        | b"-needed_framework"
        | b"-needed_library"
        | b"-non_global_symbols_no_strip_list"
        | b"-non_global_symbols_strip_list"
        | b"-o"
        | b"-objc_abi_version"
        | b"-object_path_lto"
        | b"-order_file"
        | b"-oso_prefix"
        | b"-pagezero_size"
        | b"-prune_after_lto"
        | b"-prune_interval_lto"
        | b"-read_only_relocs"
        | b"-reexport_framework"
        | b"-reexport_library"
        | b"-reexported_symbols_list"
        | b"-rpath"
        | b"-sdk_version"
        | b"-sect_diff_relocs"
        | b"-seg1addr"
        | b"-seg_addr_table_filename"
        | b"-segalign"
        | b"-segment_order"
        | b"-segs_read_only_addr"
        | b"-segs_read_write_addr"
        | b"-stack_addr"
        | b"-stack_size"
        | b"-sub_library"
        | b"-sub_umbrella"
        | b"-tvos_version_min"
        | b"-u"
        | b"-uikitformac_version_min"
        | b"-umbrella"
        | b"-unaligned_pointers"
        | b"-undefined"
        | b"-unexported_symbol"
        | b"-unexported_symbols_list"
        | b"-upward_framework"
        | b"-upward_library"
        | b"-watchos_version_min"
        | b"-weak_framework"
        | b"-weak_library"
        | b"-weak_reference_mismatches"
        | b"-why_live" => 1,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_options_consume_operands_advertised_by_darwin_lld() {
        // JAI_LLD can be a GNU-only wrapper. Query the Darwin driver directly.
        let darwin = jai_test_support::resolve_external_tool("ld64.lld").unwrap();
        let output = std::process::Command::new(darwin)
            .arg("--help-hidden")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let help = String::from_utf8(output.stdout).unwrap();
        let mut saw_rename_section = false;
        for line in help.lines().filter(|line| line.starts_with("  -")) {
            let mut words = line.split_ascii_whitespace();
            let flag = words.next().unwrap();
            let arity = words.take_while(|word| word.starts_with('<')).count();
            saw_rename_section |= flag == "-rename_section" && arity == 4;

            // Under-consuming exposes -lSystem; over-consuming hides -Lfoo.
            let mut args = vec![OsString::from(flag)];
            args.resize(arity + 1, OsString::from("-lSystem"));
            args.push(OsString::from("-Lfoo"));
            let raw = RawOptions::parse(&args).unwrap();
            assert!(!raw.links_system, "{line}");
            let mut expected = Vec::new();
            if flag == "-L" {
                expected.push(PathBuf::from("-lSystem"));
            }
            expected.push(PathBuf::from("foo"));
            assert_eq!(raw.library_paths, expected, "{line}");
        }
        assert!(saw_rename_section, "unexpected Darwin LLD help format");
    }

    #[test]
    fn option_like_operands_are_not_controls() {
        let args = [
            "-Y",
            "-Lignored",
            "-sect_diff_relocs",
            "-Z",
            "-rpath",
            "-lSystem",
            "-alias",
            "-syslibroot",
            "-Lignored",
            "-sectcreate",
            "a",
            "b",
            "-Lignored",
            "-rename_section",
            "a",
            "b",
            "c",
            "-Lignored",
            "@unread.rsp",
            "-Fframeworks",
            "-Lreal",
        ]
        .map(OsString::from);
        let raw = RawOptions::parse(&args).unwrap();
        assert_eq!(raw.library_paths, [PathBuf::from("real")]);
        assert!(raw.syslibroots.is_empty());
        assert!(!raw.links_system);
        assert!(!raw.no_standard_paths);
    }

    #[test]
    fn preserve_literal_order_and_separate_operands() {
        let args = [
            "-Z",
            "-syslibroot",
            "first",
            "-Lone",
            "-syslibroot",
            "-Ltwo",
            "-L",
            "-Lthree",
            "-lSystem",
        ]
        .map(OsString::from);
        let raw = RawOptions::parse(&args).unwrap();
        assert_eq!(raw.library_paths, ["one", "-Lthree"].map(PathBuf::from));
        assert_eq!(raw.syslibroots, ["first", "-Ltwo"].map(PathBuf::from));
        assert!(raw.links_system);
        assert!(raw.no_standard_paths);
    }

    #[cfg(unix)]
    #[test]
    fn joined_path_preserves_native_bytes() {
        use std::os::unix::ffi::OsStringExt;
        let raw = RawOptions::parse(&[OsString::from_vec(b"-Lfirst\xff".to_vec())]).unwrap();
        assert_eq!(
            raw.library_paths[0].as_os_str().as_encoded_bytes(),
            b"first\xff"
        );
    }
}
