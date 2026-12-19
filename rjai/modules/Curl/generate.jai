// Generate the Linux libcurl C declarations using the repository's
// Bindings_Generator and the libcurl headers selected by shell.nix.
// See provider.md for the two target SDK inputs.

#import "Basic";
#import "String";
#import "File";
Bindings_Generator :: #import "Bindings_Generator";
using Bindings_Generator;

#scope_module

main :: () {
    args := get_command_line_arguments();
    if args.count != 6 || (args[1] != "x64" && args[1] != "arm64") {
        log_error("Usage: generator <x64|arm64> <target-sysroot> <curl-include-dir> <curl-lib-dir> <output.jai>");
        exit(2);
    }
    options: Generate_Bindings_Options;
    options.os = .LINUX;
    options.cpu = ifx args[1] == "arm64" then .ARM64 else .X64;
    options.use_host_system_include_fallback = false;
    options.try_to_preserve_comments = false;
    array_add(*options.extra_clang_arguments, tprint("--sysroot=%", args[2]));
    // Plain char occurs in byte buffers and C strings, not by-value arguments.
    array_add(*options.extra_clang_arguments, "-funsigned-char");
    array_add(*options.extra_clang_arguments, "-DCURL_DISABLE_TYPECHECK");
    options.visitor = curl_visitor;
    options.visitor_text_lifetime = .PASS;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_printf_wrappers = false;
    options.log_unsupported = true;

    include_root := args[3];
    library := tprint("%/libcurl.so", args[4]);
    if !matches_target(library, args[1]) {
        log_error("Expected a Linux % ELF shared object at %.", args[1], library);
        exit(1);
    }
    array_add(*options.path_fragments_to_treat_as_non_system_paths, "curl/");
    array_add(*options.include_paths, include_root);
    array_add(*options.libraries, .{filename = library, identifier = "libcurl"});
    array_add(*options.source_files, tprint("%/curl/curl.h", include_root));
    array_add(*options.source_files, tprint("%/curl/websockets.h", include_root));

    options.header = #string HEADER
// Generated from the pinned libcurl headers. See provider.md.
HEADER;

    builder, success := generate_bindings(options, log_results = true);
    defer free_buffers(*builder);
    if !success exit(1);
    if Bindings_Generator.write_generated_output(args[5], *builder, normalize_final_newline = true) != .PUBLISHED {
        log_error("Could not write Curl declarations to %.", args[5]);
        exit(1);
    }
    log("Generated Curl declarations from the pinned libcurl headers.");
}

// The symbol reader accepts either machine. Check the selected file before
// giving it to the generator, especially when cross-generating on x86-64.
matches_target :: (path: string, cpu: string) -> bool {
    file, opened := file_open(path);
    if !opened return false;
    defer file_close(*file);
    header: [20] u8;
    ok, count := file_read(file, header.data, header.count);
    if !ok || count != header.count return false;
    machine := ifx cpu == "arm64" then 183 else 62; // EM_AARCH64 / EM_X86_64
    return header[0] == 127 && header[1] == #char "E" && header[2] == #char "L" && header[3] == #char "F"
        && header[4] == 2 && header[5] == 1 // ELF64, little endian
        && header[16] == 3 && header[17] == 0 // ET_DYN
        && header[18] == machine && header[19] == 0;
}

curl_visitor :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    // Do not export compiler or generator switches.
    if decl.kind == .MACRO_DEFINITION && (begins_with(decl.name, "__") || decl.name == "CURL_DISABLE_TYPECHECK") {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
    }
    return .RECURSE;
}
