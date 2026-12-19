#import "Basic";
#import "Bindings_Generator";

Case :: enum { VALID; CHANGED_SIGNATURE; MISSING_ENUM; }
scenario: Case;

omit_callback :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if scenario == .CHANGED_SIGNATURE && decl.name == "Provider_Callback" {
        // Same root pointer and layout, different return register class.
        decl.type.pointer_to.type_of_function.return_type = context.generator.type_def_float;
    }
    if decl.name == "Provider_Callback" || decl.name == "Provider_Result"
        || (scenario == .MISSING_ENUM && decl.name == "Provider_Kind") {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    return .RECURSE;
}

main :: () {
    options: Generate_Bindings_Options;
    options.visitor = omit_callback;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    array_add(*options.extra_clang_arguments, "-x", "c++", "-std=c++11");
    array_add(*options.source_files, "provider_edges.hpp");
    array_add(*options.libraries, .{filename = "libprovider_edges.a", identifier = "peer"});
    if !generate_bindings(options, "generated.jai") exit(1);
    scenario = .CHANGED_SIGNATURE;
    if generate_bindings(options, "rejected.jai") exit(1);
    scenario = .MISSING_ENUM;
    if generate_bindings(options, "rejected.jai") exit(1);
}
