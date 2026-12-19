// In a scratch directory with both Jai fixtures, prepare the C++ peer:
// echo 'int byte_range(const char *b, const char *e, char *out, char *unused) { return !unused && *out==42 && e-b==3 && b[0]==65 && b[1]==0 && b[2]==66; }' | c++ -x c++ -c -o range.o -
// ar rcs librange.a range.o
// Run this generator, then use_string_wrapper.jai. Check each bad wrapper by
// substituting bad_integer.jai or bad_pointer.jai for generated.jai in the
// consumer: both must fail type checking, not convert to a char pointer.
#import "Basic";
#import "File";
#import "Bindings_Generator";

wrap :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .FUNCTION decl.decl_flags |= .NEEDS_ARGUMENT_WRAPPER;
    return .RECURSE;
}

Selection :: enum { VALID; BAD_INTEGER; BAD_POINTER; FOREIGN_STRING; LOOKALIKE; }
selection: Selection;

select_arguments :: (func: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> []*Declaration {
    if mode == .FOREIGN_DECLARATION && selection != .FOREIGN_STRING return type.arguments;
    args: [..]*Declaration;
    first := New(Declaration);
    first.* = type.arguments[0].*;
    array_add(*args, first);
    if mode == .INNER_WRAPPER_CALL {
        first.output_name = "observe(text.data)";
        last := New(Declaration);
        last.* = type.arguments[0].*;
        last.output_name = "text.data + text.count";
        array_add(*args, last);
    } else {
        first.output_name = "text";
        first.type = context.generator.type_def_jai_string;
        if selection == .LOOKALIKE {
            copy := New(CType);
            copy.* = first.type.*;
            first.type = copy;
        }
    }
    // A separate char* slot accepts a signed byte pointer, not an arbitrary
    // expression just because another argument came from a Jai string.
    extra := New(Declaration);
    extra.* = type.arguments[2].*;
    if mode == .INNER_WRAPPER_CALL {
        if selection == .BAD_INTEGER extra.output_name = "text.count";
        if selection == .BAD_POINTER extra.output_name = "*text.count";
    }
    array_add(*args, extra);
    if mode == .INNER_WRAPPER_CALL {
        unused := New(Declaration);
        unused.* = type.arguments[3].*;
        unused.output_name = "null";
        array_add(*args, unused);
    }
    return args;
}

main :: () {
    assert(write_entire_file("range.hpp", "int byte_range(const char *begin, const char *end, char *out, char *unused);\n"));
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.visitor = wrap;
    options.get_func_args_for_printing = select_arguments;
    array_add(*options.source_files, "range.hpp");
    array_add(*options.libraries, .{filename = "librange.a"});
    if !generate_bindings(options, "generated.jai") exit(1);
    selection = .BAD_INTEGER;
    if !generate_bindings(options, "bad_integer.jai") exit(1);
    selection = .BAD_POINTER;
    if !generate_bindings(options, "bad_pointer.jai") exit(1);
    selection = .FOREIGN_STRING;
    if generate_bindings(options, "rejected.jai") exit(1);
    selection = .LOOKALIKE;
    if generate_bindings(options, "rejected.jai") exit(1);
}
