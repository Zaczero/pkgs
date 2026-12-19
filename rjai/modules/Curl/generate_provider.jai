// Generate libcurl declarations from one selected provider's target headers.

#import "Basic";
#import "String";
#import "File";
Bindings_Generator :: #import "Bindings_Generator";
using Bindings_Generator;

#scope_module

#load "../Bindings_Generator/parsed_inputs.jai";

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count < 6 || (args[5] != "x64" && args[5] != "arm64") {
        print("Usage: curl-generator <configured-include-root> <parsed-input-directory> <output.jai> <provider-library> <x64|arm64> [clang arguments...]\n");
        exit(2);
    }
    parsed: Parsed_Inputs;
    parsed.directory = args[2];
    options: Generate_Bindings_Options;
    options.os = .LINUX;
    options.cpu = ifx args[5] == "arm64" then .ARM64 else .X64;
    options.use_host_system_include_fallback = false;
    options.parsed_source_visitor = retain_parsed_input;
    options.parsed_source_data = *parsed;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_printf_wrappers = false;
    options.log_unsupported = true;

    array_add(*options.include_paths, args[1]);
    array_add(*options.path_fragments_to_treat_as_non_system_paths, "curl/");
    array_add(*options.source_files, tprint("%/curl/curl.h", args[1]));
    array_add(*options.source_files, tprint("%/curl/websockets.h", args[1]));
    array_add(*options.libraries, .{filename = args[4], identifier = "libcurl"});
    index := 6;
    while index < args.count {
        array_add(*options.extra_clang_arguments, args[index]);
        index += 1;
    }

    options.header = #string HEADER
// Generated from the selected target libcurl provider's configured headers.
HEADER;

    builder, success := generate_bindings(options, log_results = true);
    if !success {
        free_buffers(*builder);
        exit(1);
    }
    published := Bindings_Generator.write_generated_output(args[3], *builder);
    free_buffers(*builder);
    if published != .PUBLISHED {
        log_error("Could not publish generated Curl declarations.");
        exit(1);
    }
    log("Generated Curl declarations in \"%\".", args[3]);
}
