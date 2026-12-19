// Exercises canonical aliases through C++ namespace ownership.

#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.log_unsupported = true;
    array_add(*options.source_files, "include/bindings_alias_fixture.hpp");
    options.visitor = visitor;
    if !generate_bindings(options, "generated_aliases.jai") exit(1);
}

visitor :: (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .NAMESPACE && decl.name == "Omitted_Alias_Scope" {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if decl.kind == .TYPEDEF && decl.name == "s8" decl.output_name = "C_Unsigned_S8";
    return .RECURSE;
}
