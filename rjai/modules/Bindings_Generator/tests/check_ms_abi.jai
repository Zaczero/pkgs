// Linux x64 cannot expose an MS ABI function through its native C callable form.
#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    options.strip_flags = 0;
    array_add(*options.source_files, "include/cast_ms_unsupported.hpp");

    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);
    print("ms_abi rejected");
}
