// A required callback exposing long double cannot be admitted as a Jai value.
#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    options.strip_flags = 0;
    array_add(*options.source_files, "include/cast_required_unsupported.hpp");
    array_add(*options.system_include_paths, "system");

    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);
    print("required callback rejected");
}
