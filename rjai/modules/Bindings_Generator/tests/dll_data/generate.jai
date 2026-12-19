#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.source_files, "peer.h");
    defer array_free(options.source_files);
    array_add(*options.libraries, .{filename = "peer"});
    defer array_free(options.libraries);
    // Both peer.dll.lib and peer.lib are present. Only the latter is static.
    if !generate_bindings(options, "imported.jai") exit(1);
    options.libraries[0].filename = "peer.lib";
    if !generate_bindings(options, "static_peer.jai") exit(2);
    array_add(*options.source_files, "mixed.h");
    options.libraries[0].filename = "lib/mixed";
    if !generate_bindings(options, "combined.jai") exit(3);
}
