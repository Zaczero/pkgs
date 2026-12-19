// Active macro names are suppressed before ordinary C enum lookup resumes.
#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    array_add(*options.source_files, "include/bindings_self_reference.h");

    if !generate_bindings(options, "generated.jai") exit(1);
}
