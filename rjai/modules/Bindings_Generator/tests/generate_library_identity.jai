#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.strip_flags = 0;
    array_add(*options.source_files, "include/library_identity.h");
    array_add(*options.include_paths, "include");
    array_add(*options.libraries, .{filename = "libidentity.a"});
    array_add(*options.library_search_paths, "lib");
    if !generate_bindings(options, "generated.jai") exit(1);
}
