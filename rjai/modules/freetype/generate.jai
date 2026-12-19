#load "recipe.jai";

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    help :: #string HELP
Usage: generate INCLUDE_DIRECTORY ARCHIVE_DIRECTORY RECIPE_DIRECTORY OUTPUT_FILENAME [TARGET [SYSROOT [CLANG_RESOURCE_DIR]]]
Generate bindings from the provider's configured include tree and libfreetype.a (Windows: freetype.lib).
TARGET is linux-x86_64-gnu (default), linux-aarch64-gnu, aarch64-freestanding,
windows-x86_64-msvc, windows-aarch64-msvc, macos-x86_64, macos-aarch64, or wasm64.
RECIPE_DIRECTORY contains carriers.h and constants.def. Use absolute input paths.
CLANG_RESOURCE_DIR selects the builtin headers matching the selected libclang.
Writes OUTPUT_FILENAME only after all required carriers are accepted.
    HELP;
    if args.count == 2 && (args[1] == "--help" || args[1] == "-h") {
        print("%", help);
        return;
    }
    if args.count < 5 || args.count > 8 {
        log_error("%", help);
        exit(2);
    }
    target_os: Operating_System_Tag = .LINUX;
    target_cpu: CPU_Tag = .X64;
    target_triple := "";
    if args.count >= 6 {
        if args[5] == "linux-aarch64-gnu" {
            target_cpu = .ARM64;
        } else if args[5] == "aarch64-freestanding" {
            target_cpu = .ARM64;
            target_triple = "aarch64-unknown-none";
        } else if args[5] == "windows-x86_64-msvc" || args[5] == "windows-aarch64-msvc" {
            target_os = .WINDOWS;
            target_cpu = ifx args[5] == "windows-aarch64-msvc" then .ARM64 else .X64;
        } else if args[5] == "macos-x86_64" {
            target_os = .MACOS;
        } else if args[5] == "macos-aarch64" {
            target_os = .MACOS;
            target_cpu = .ARM64;
        } else if args[5] == "wasm64" {
            target_os = .WASM;
            target_cpu = .CUSTOM;
        } else if args[5] != "linux-x86_64-gnu" {
            log_error("freetype: unknown target %", args[5]);
            exit(2);
        }
    }
    target_sysroot := ifx args.count >= 7 then args[6] else "";
    resource_dir := ifx args.count == 8 then args[7] else "";
    if args.count == 8 && (!target_sysroot || !resource_dir) {
        log_error("freetype: provide both the SDK sysroot and Clang resource directory");
        exit(2);
    }
    // Both Windows architectures use the developer shell's SDK headers.
    if target_os != OS || (target_cpu != CPU && target_os != .WINDOWS) || target_triple {
        if !target_sysroot {
            log_error("freetype: cross-target generation requires the selected target sysroot");
            exit(2);
        }
    }
    if !generate_freetype(args[1], args[2], args[3], args[4], target_os, target_cpu, target_triple, target_sysroot, resource_dir) exit(1);
}
