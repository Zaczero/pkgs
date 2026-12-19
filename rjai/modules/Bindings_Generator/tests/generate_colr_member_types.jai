#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.source_files, "include/colr_member_types.h");
    if !generate_bindings(options, "colr_member_types.jai") exit(1);
    print("generated typed COLR fixture\n");
}
