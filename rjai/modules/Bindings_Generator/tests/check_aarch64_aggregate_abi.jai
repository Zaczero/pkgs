// Keep AArch64 C aggregate declarations target-profile driven; do not apply an
// x86-only ABI rejection in the generator.
#import "Basic";
#import "String";
#import "Bindings_Generator";

omit_value_function: bool;

main :: () {
    options: Generate_Bindings_Options;
    options.os = .LINUX;
    options.cpu = .ARM64;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.strip_flags = 0;
    array_add(*options.libraries, .{filename = "libfixture", identifier = "fixture"});
    array_add(*options.source_files, "include/aarch64_aggregate.h");
    array_add(*options.source_files, "include/aarch64_reference.hpp");
    options.visitor = visit_aarch64_aggregate;

    omit_value_function = true;
    pointer_output, accepted := generate_bindings(options, log_results = false);
    assert(accepted);
    pointer_text := builder_to_string(*pointer_output);
    defer free(pointer_text.data);
    free_buffers(*pointer_output);
    assert(contains(pointer_text, "aarch64_take_pointer :: (value: *Aarch64_Record"));
    assert(!contains(pointer_text, "aarch64_take_value ::"));

    omit_value_function = false;
    value_output, value_accepted := generate_bindings(options, log_results = false);
    assert(value_accepted);
    value_text := builder_to_string(*value_output);
    defer free(value_text.data);
    free_buffers(*value_output);
    assert(contains(value_text, "Aarch64_Record :: struct"));
    assert(contains(value_text, "aarch64_take_value :: (value: Aarch64_Record"));
    print("AArch64 aggregate C declarations passed");
}

visit_aarch64_aggregate :: (
    declaration: *Declaration,
    parent: *Declaration,
) -> Declaration_Visit_Result {
    if declaration.kind == .FUNCTION
        && (declaration.name == "aarch64_direct_int_reference"
            || declaration.name == "aarch64_typedef_int_reference"
            || declaration.name == "aarch64_direct_aligned_reference"
            || declaration.name == "aarch64_typedef_aligned_reference")
    {
        function := cast(*Function) declaration;
        signature := function.type.type_of_function;
        assert(signature && signature.arguments.count == 1);
        argument := signature.arguments[0].type;
        assert(
            argument.size == 8 && argument.alignment == 8,
            "AArch64 reference carrier must use the selected 64-bit target pointer geometry",
        );
        if declaration.name == "aarch64_typedef_int_reference"
            || declaration.name == "aarch64_typedef_aligned_reference"
        {
            assert(argument.type_of_typedef != null);
        } else {
            assert(argument.pointer_to != null);
        }
    }
    if omit_value_function && declaration.name == "aarch64_take_value" {
        declaration.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    return .RECURSE;
}
