// Run beside the constructor_defaults headers and libdefaults.a; then run use_cpp_defaults.jai.
#import "Basic";
#import "Bindings_Generator";

inspect :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .STRUCT && decl.name == "Pair" decl.output_name = "Point";
    if decl.kind == .STRUCT && decl.name == "Four" {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if decl.kind == .MACRO_DEFINITION && decl.name == "EDITED_X" {
        assert(decl.expression && decl.expression.kind == .LITERAL);
        (cast(*Literal) decl.expression).raw_value = "cast(s32) 6";
    }
    if parent && parent.kind == .FUNCTION && decl.name == "p" {
        assert(decl.expression && decl.expression.kind == .STRUCT_LITERAL);
        literal := cast(*Struct_Literal) decl.expression;
        assert(literal.struct_type.type_of_struct.name == "Pair");
        assert(literal.arguments.count == 2);
        for literal.arguments assert((cast(*Literal) it).literal_kind == .FLOATING_POINT);
        if parent.name == "edited" {
            (cast(*Literal) literal.arguments[1]).raw_value = "7.0";
        }
    }
    return .RECURSE;
}

required: string;
select_required :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .FUNCTION && !parent && decl.name != required {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    return .RECURSE;
}

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    options.visitor = inspect;
    array_add(*options.source_files, "constructor_defaults.hpp", "constructor_default_empty.hpp");
    array_add(*options.libraries, .{filename = "libdefaults.a"});
    if !generate_bindings(options, "generated.jai") exit(1);

    for .[
        "-DTAKE_MARKER", "-DMAKE_MARKER", "-DTAKE_TAGGED", "-DTAKE_ARRAY",
        "-DEMPTY_BASE", "-DDATA_BASE", "-DOVERLAP",
    ] {
        invalid: Generate_Bindings_Options;
        array_add(*invalid.source_files, "constructor_default_empty.hpp");
        array_add(*invalid.libraries, .{filename = "libdefaults.a"});
        array_add(*invalid.extra_clang_arguments, it);
        if generate_bindings(invalid, "rejected.jai") exit(1);
    }

    unsupported: Generate_Bindings_Options;
    array_add(*unsupported.source_files, "constructor_default_computed.hpp");
    if generate_bindings(unsupported, "rejected.jai") exit(1);
    unsupported.source_files[0] = "constructor_default_lifetime.hpp";
    if generate_bindings(unsupported, "rejected.jai") exit(1);
    unsupported.source_files[0] = "constructor_default_inexact.hpp";
    if generate_bindings(unsupported, "rejected.jai") exit(1);

    unsupported.source_files[0] = "constructor_default_transport.hpp";
    unsupported.visitor = select_required;
    array_add(*unsupported.libraries, .{filename = "libdefaults.a"});
    for .[
        "take_copy", "take_move", "take_destroy", "take_deleted",
        "take_assigned", "take_embedded", "take_packed",
    ] {
        required = it;
        if generate_bindings(unsupported, "rejected.jai") exit(1);
    }
}
