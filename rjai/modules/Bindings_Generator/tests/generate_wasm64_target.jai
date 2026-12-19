#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.os = .WASM;
    options.cpu = .CUSTOM;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    array_add(*options.source_files, "include/bindings_wasm64_target.h");
    if !generate_bindings(options, "generated_wasm64.jai") exit(1);
}
