#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.libraries, .{filename = "libarray_typedefs"});
    array_add(*options.library_search_paths, "lib");
    array_add(*options.source_files, "include/array_typedefs.h");
    if !generate_bindings(options, "generated.jai") exit(1);
}
