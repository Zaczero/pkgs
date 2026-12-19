// Exercises required C/C++ forms that have no exact Jai value representation.
#import "Basic";
#import "File";
#import "Bindings_Generator";

selected_function: string;
selected_field: string;

#run {
    assert(generate_opaque_c_group());
    assert(generate_opaque_cpp());
    assert(generate_supported_scalars());
    assert(generate_layout_only_callback_field());
    assert(generate_layout_only_forms());
    assert(generate_supported_opaque_pointer_record());

    for .[
        "cast_required_long_double",
        "cast_required_long_double_result",
        "cast_required_vector",
        "cast_required_atomic",
        "cast_required_no_prototype_callback",
        "cast_required_no_prototype",
    ] assert_rejected_c(it);
    assert_rejected_windows_long_double_geometry();
    assert_rejected_cpp("cast_required_non_pod");
    assert_rejected_cpp("cast_required_block_pointer");
    assert_unspellable_family_matrix();
}

main :: () {}

options_for :: (source: string, cpp: bool) -> Generate_Bindings_Options {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_library_declarations = false;
    options.log_unsupported = true;
    options.strip_flags = 0;
    options.visitor = select_source_declarations;
    array_add(*options.source_files, source);
    array_add(*options.system_include_paths, "system");
    array_add(*options.libraries, .{
        filename = "cast_unsupported",
        identifier = "cast_unsupported",
    });
    array_add(*options.library_search_paths, "lib");
    if !cpp array_add(*options.extra_clang_arguments, "-std=c11");
    else array_add(*options.extra_clang_arguments, "-fblocks");
    return options;
}

write_generated_bindings :: (
    options: Generate_Bindings_Options,
    output_filename: string,
) -> bool {
    output, succeeded := generate_bindings(options, log_results = false);
    if !succeeded {
        free_buffers(*output);
        return false;
    }
    text := builder_to_string(*output);
    free_buffers(*output);
    defer free(text.data);
    return write_entire_file(output_filename, text);
}

generate_opaque_c_group :: () -> bool {
    selected_function = "__OPAQUE_C";
    options := options_for("include/cast_unsupported_c.h", false);
    defer release_options(*options);
    array_add(
        *options.source_files, "include/cast_opaque_unspellable_c.h",
    );
    return write_generated_bindings(options, "opaque_c_bindings.jai");
}

generate_opaque_cpp :: () -> bool {
    selected_function = "cast_opaque_nonpod_pointer";
    options := options_for("include/cast_unsupported_cpp.hpp", true);
    defer release_options(*options);
    return write_generated_bindings(options, "opaque_cpp_bindings.jai");
}

generate_supported_scalars :: () -> bool {
    selected_function = "__SUPPORTED_SCALARS";
    options := options_for("include/cast_supported_scalars.h", false);
    defer release_options(*options);
    return write_generated_bindings(options, "supported_scalars_bindings.jai");
}

generate_layout_only_callback_field :: () -> bool {
    selected_function = "__LAYOUT_ONLY";
    selected_field = "";
    options := options_for("include/cast_required_callback_field.h", false);
    defer release_options(*options);
    return write_generated_bindings(options, "callback_field_bindings.jai");
}

generate_supported_opaque_pointer_record :: () -> bool {
    selected_function = "cast_supported_pointer_record";
    selected_field = "";
    options := options_for("include/cast_required_unspellable.h", false);
    defer release_options(*options);
    array_add(*options.extra_clang_arguments, "-DCAST_UNSPELLABLE_FAMILY=1");
    array_add(*options.extra_clang_arguments, "-DCAST_UNSPELLABLE_EDGE=8");
    return write_generated_bindings(
        options, "opaque_pointer_record_bindings.jai",
    );
}

generate_layout_only_forms :: () -> bool {
    selected_function = "__LAYOUT_ONLY";
    selected_field = "";
    options := options_for("include/cast_unspellable_layouts.h", false);
    defer release_options(*options);
    return write_generated_bindings(options, "layout_only_bindings.jai");
}

assert_rejected_c :: (name: string) {
    selected_function = name;
    options := options_for("include/cast_unsupported_c.h", false);
    defer release_options(*options);
    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);
}

assert_rejected_windows_long_double_geometry :: () {
    selected_function = "cast_required_long_double_result";
    options := options_for("include/cast_unsupported_c.h", false);
    options.os = .WINDOWS;
    options.cpu = .X64;
    defer release_options(*options);
    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);
}

assert_rejected_cpp :: (name: string) {
    selected_function = name;
    options := options_for("include/cast_unsupported_cpp.hpp", true);
    defer release_options(*options);
    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);
}

assert_unspellable_family_matrix :: () {
    // Families 1, 5 and 8 parameter forms and family 1's result form are
    // exercised by the named declarations in cast_unsupported_c.h.
    assert_rejected_unspellable_case(2, 1, "cast_required_parameter");
    assert_rejected_unspellable_case(3, 1, "cast_required_parameter");
    assert_rejected_unspellable_case(6, 1, "cast_required_parameter");
    assert_rejected_unspellable_case(7, 1, "cast_required_parameter");
    assert_rejected_unspellable_case(2, 2, "cast_required_result");
    assert_rejected_unspellable_case(3, 2, "cast_required_result");
    assert_rejected_unspellable_case(5, 2, "cast_required_result");
    assert_rejected_unspellable_case(6, 2, "cast_required_result");
    assert_rejected_unspellable_case(7, 2, "cast_required_result");

    for family: 1..8 {
        assert_rejected_unspellable_case(family, 3, "");
        assert_rejected_unspellable_case(family, 4, "");
        assert_rejected_unspellable_case(
            family, 5, "cast_required_record",
        );
        assert_rejected_unspellable_case(
            family, 6, "cast_required_union",
        );
        assert_rejected_unspellable_case(
            family, 7, "cast_required_hidden_record",
        );
    }
}

assert_rejected_unspellable_case :: (
    family: s64,
    edge: s64,
    function_name: string,
) {
    selected_function = function_name;
    selected_field = ifx edge >= 5 then "payload" else "";
    options := options_for("include/cast_required_unspellable.h", false);
    defer release_options(*options);
    array_add(
        *options.extra_clang_arguments,
        tprint("-DCAST_UNSPELLABLE_FAMILY=%", family),
    );
    array_add(
        *options.extra_clang_arguments,
        tprint("-DCAST_UNSPELLABLE_EDGE=%", edge),
    );
    output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*output) == 0);
    free_buffers(*output);
}

select_source_declarations :: (
    declaration: *Declaration,
    parent: *Declaration,
) -> Declaration_Visit_Result {
    if selected_field && parent && declaration.kind == .DECLARATION
        && declaration.name == selected_field
    {
        declaration.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if declaration.kind != .FUNCTION return .RECURSE;
    if selected_function == "__OPAQUE_C"
        && begins_with(declaration.name, "cast_opaque_")
    {
        return .RECURSE;
    }
    if selected_function == "__SUPPORTED_SCALARS"
        && begins_with(declaration.name, "cast_supported_")
    {
        return .RECURSE;
    }
    if declaration.name == selected_function return .RECURSE;
    declaration.decl_flags |= .OMIT_FROM_OUTPUT;
    return .STOP;
}

release_options :: (options: *Generate_Bindings_Options) {
    array_free(options.source_files);
    array_free(options.system_include_paths);
    array_free(options.extra_clang_arguments);
    array_free(options.libraries);
    array_free(options.library_search_paths);
}
