// Paired providers exercise valid and out-of-range C++ enum conversion.
#import "Basic";
#import "String";
#import "Bindings_Generator";

removed_extreme := false;
remove_extreme :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .ENUM && decl.name == "Unfixed_Count" {
        owner := cast(*Enum) decl;
        assert(owner.enumerates.count == 3 && owner.enumerates[2].name == "Unfixed_Count_Negative");
        owner.enumerates.count -= 1;
        removed_extreme = true;
    }
    return .RECURSE;
}

main :: () {
    valid_options: Generate_Bindings_Options;
    valid_options.add_generator_command = false;
    array_add(*valid_options.libraries, .{filename = "librange.a"});
    valid_options.generate_compile_time_struct_checks = false;
    array_add(*valid_options.source_files, "include/cxx_enum_range_valid.hpp");
    valid_output, valid_succeeded := generate_bindings(valid_options, log_results = false);
    defer free_buffers(*valid_output);
    if !valid_succeeded exit(1);
    valid_text := builder_to_string(*valid_output);
    defer free(valid_text.data);
    assert(contains(valid_text, "range_valid_default :: (value: Unfixed_Count = cast(Unfixed_Count) 3)"), valid_text);

    // -4 extends the range to [-4, 3]. After the callback only [0, 1]
    // remains; the default must not reuse the original range.
    valid_options.visitor = remove_extreme;
    edited_output, edited_succeeded := generate_bindings(valid_options, log_results = false);
    defer free_buffers(*edited_output);
    assert(removed_extreme && !edited_succeeded);

    failure_options: Generate_Bindings_Options;
    failure_options.add_generator_command = false;
    array_add(*failure_options.libraries, .{filename = "librange.a"});
    failure_options.generate_compile_time_struct_checks = false;
    array_add(*failure_options.source_files, "include/cxx_enum_range_failure.hpp");
    failure_output, failure_succeeded := generate_bindings(
        failure_options, log_results = false,
    );
    defer free_buffers(*failure_output);
    if failure_succeeded exit(1);
    print("C++ enum range rejection observed\n");
}
