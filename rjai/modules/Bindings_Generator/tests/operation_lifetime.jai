// Run from a fixture directory with operation_outer.h and operation_inner.h
// under include/. Never query retained CXFile handles after generation returns.

#import "Basic";
#import "String";
#import "Bindings_Generator";

retained_generator: *Generator;
retained_record: *Struct;
retained_function: *Function;
retained_anonymous_record: *Struct;
retained_anonymous_type: *CType;
retained_pair_function: *Function;
retained_file: CXFile;
retained_filename: string;
visited := false;
will_print_called := false;
argument_calls: s64;
late_count: *Typedef;
late_visits: s64;
nested_generations: s64;

main :: () {
    sentinel: Generator;
    context.generator = *sentinel;
    options := outer_options();
    nested_generations = 0;
    output, ok := generate_bindings(options, log_results = false);
    assert(ok);
    defer free_buffers(*output);
    assert(context.generator == *sentinel);
    assert(visited && will_print_called && argument_calls == 3 && late_visits == 1);
    assert(
        retained_record && retained_function && retained_anonymous_record
        && retained_anonymous_type && retained_pair_function,
    );
    assert(retained_anonymous_record.type == retained_anonymous_type);
    assert(retained_anonymous_type.type_of_struct == retained_anonymous_record);
    assert(nested_generations > 1);
    assert(retained_record.location.file == retained_file);
    assert(ends_with(retained_filename, "operation_outer.h"));
    assert(retained_record.comment.text != "");

    // Exercise the by-value output without a reset that could conceal a
    // stale current_buffer pointer.
    append(*output, "// caller appended\n");
    text := builder_to_string(*output);
    defer free(text.data);
    assert(contains(text, "OPERATION_NUMBER :: cast(s32) 37;"));
    assert(contains(text, "OPERATION_ALIAS :: OPERATION_NUMBER"));
    assert(contains(text, "\"outer-lived\""));
    assert(contains(text, "Retained_Count"));
    assert(contains(text, "operation_pair ::"));
    assert(contains(text, "Visited_Count :: s32;"));
    assert(contains(text, "Pair :: struct"));
    assert(contains(text, "__bindings_generator_body_owner_"));
    assert(contains(text, "// caller appended"));
    assert(!contains(text, "Inner_Record"));

    push_context context {
        context.generator = retained_generator;
        builder: String_Builder;
        defer free_buffers(*builder);
        print_type_to_builder(*builder, retained_function.type);
        spelling := builder_to_string(*builder);
        defer free(spelling.data);
        assert(contains(spelling, "cast(Retained_Count) 31"));
        target := cast(*Type_Cast) retained_function.type.type_of_function.arguments[0].expression;
        assert(target.type_name == "Operation_Count");
        target.type_name = "Missing_Count";
        edited: String_Builder;
        defer free_buffers(*edited);
        print_type_to_builder(*edited, retained_function.type);
        edited_spelling := builder_to_string(*edited);
        defer free(edited_spelling.data);
        assert(edited.failed && !contains(edited_spelling, "cast(Retained_Count)"));
        assert(retained_record.declarations[0].name == "count");

        pair_builder: String_Builder;
        defer free_buffers(*pair_builder);
        print_type_to_builder(*pair_builder, retained_pair_function.type);
        pair_spelling := builder_to_string(*pair_builder);
        defer free(pair_spelling.data);
        assert(!pair_builder.failed && contains(pair_spelling, "Pair"));

        owner_builder: String_Builder;
        defer free_buffers(*owner_builder);
        print_type_to_builder(*owner_builder, retained_anonymous_record.type);
        owner_spelling := builder_to_string(*owner_builder);
        defer free(owner_spelling.data);
        assert(!owner_builder.failed);
        assert(contains(owner_spelling, "__bindings_generator_body_owner_"));
    }
    assert(context.generator == *sentinel);

    missing := outer_options();
    missing.source_files.count = 0;
    array_add(*missing.source_files, "include/absent-operation-header.h");
    failed_output, succeeded := generate_bindings(missing, log_results = false);
    assert(!succeeded);
    assert(builder_string_length(*failed_output) == 0);
    free_buffers(*failed_output);
    assert(context.generator == *sentinel);

    // Libclang diagnostics occur after successful native-owner acquisition.
    invalid := outer_options();
    array_add(*invalid.extra_clang_arguments, "-DOperation_Count=)");
    diagnostic_output, accepted := generate_bindings(invalid, log_results = false);
    assert(!accepted);
    assert(builder_string_length(*diagnostic_output) == 0);
    free_buffers(*diagnostic_output);
    assert(context.generator == *sentinel);
}

outer_options :: () -> Generate_Bindings_Options {
    options: Generate_Bindings_Options;
    array_add(*options.source_files, "include/operation_outer.h");
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.strip_flags = 0;
    array_add(*options.libraries, .{filename = "libfixture", identifier = "fixture"});
    options.visitor = visit_outer;
    options.will_print_bindings = before_print;
    options.get_func_args_for_printing = printed_arguments;
    return options;
}

copy_filename :: (file: CXFile) -> string {
    native := clang_getFileName(file);
    defer clang_disposeString(native);
    return copy_string(to_string(clang_getCString(native)));
}

visit_outer :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    retained_generator = context.generator;
    if decl == cast(*Declaration) late_count {
        assert(!parent && argument_calls == 3);
        late_visits += 1;
        decl.output_name = "Visited_Count";
    }
    if decl.name == "Operation_Record" {
        visited = true;
        retained_record = cast(*Struct) decl;
        retained_file = decl.location.file;
        retained_filename = copy_filename(retained_file);
    }
    if decl.kind == .STRUCT && !decl.name && decl.parent
        && decl.parent.name == "Operation_Anonymous_Outer"
    {
        retained_anonymous_record = cast(*Struct) decl;
        retained_anonymous_type = decl.type;
        // Force a separate owner: unlike an ordinary naturally aligned
        // anonymous body, a visitor-edited layout needs a retained plan.
        retained_anonymous_record.flags |= .IS_PACKED;
    }
    if decl.name == "Operation_Count" decl.output_name = "Retained_Count";
    if decl.name == "operation_add" {
        retained_function = cast(*Function) decl;
        retained_function.decl_flags |= .NEEDS_ARGUMENT_WRAPPER;
    }
    if decl.name == "operation_pair"
        retained_pair_function = cast(*Function) decl;
    context.generator = null;
    context.allocator = temp;
    return .RECURSE;
}

before_print :: () {
    assert(!will_print_called && visited && retained_function && retained_pair_function);
    assert(retained_function.library_index == 0 && retained_pair_function.library_index == 0);
    will_print_called = true;
    assert(context.generator == retained_generator);
    filename_owner := context.allocator;
    later_filename := copy_filename(retained_file);
    defer free(later_filename.data, filename_owner);
    assert(later_filename == retained_filename);
    nested_generation();
    nested_generations += 1;
    assert(context.generator == retained_generator);
    context.generator = null;
    context.allocator = temp;
}

printed_arguments :: (func: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration {
    modes := Arg_Print_Mode.[.FOREIGN_DECLARATION, .OUTER_WRAPPER, .INNER_WRAPPER_CALL];
    assert(will_print_called && func == retained_function);
    assert(argument_calls < modes.count && mode == modes[argument_calls]);
    argument_calls += 1;
    assert(context.generator == retained_generator);
    nested_generation();
    nested_generations += 1;
    later_filename := copy_filename(retained_file);
    defer free(later_filename.data);
    assert(later_filename == retained_filename);
    if func == retained_function && mode == .FOREIGN_DECLARATION {
        literal := New(Literal);
        assert(literal != null);
        literal.literal_kind = .INTEGER;
        literal.raw_value = tprint("%", 31);
        target := New(Type_Cast);
        assert(target != null);
        target.kind = .TYPE_CAST;
        target.type_name = "Operation_Count";
        target.operand = cast(*Expression) literal;
        type.arguments[0].expression = cast(*Expression) target;
    } else if func == retained_function && mode == .OUTER_WRAPPER {
        reset_temporary_storage();
        clobber := cast(*u8) alloc(4096, temp);
        assert(clobber != null);
        for i: 0..4095 clobber[i] = 0xff;
    } else if mode == .INNER_WRAPPER_CALL {
        // The next ordinary signature (operation_pair) rebuilds the global
        // index. That must not suppress the visitor for this new root.
        late_count = New(Typedef);
        assert(late_count != null);
        late_count.kind = .TYPEDEF;
        late_count.name = "Pending_Count";
        late_count.output_name = late_count.name;
        late_count.type = context.generator.type_def_s32;
        array_add(*context.generator.global_scope.members, cast(*Declaration) late_count);
        context.generator.options.get_func_args_for_printing = null;
    }
    context.generator = null;
    return type.arguments;
}

nested_generation :: () {
    outer := context.generator;
    options: Generate_Bindings_Options;
    array_add(*options.source_files, "include/operation_inner.h");
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_library_declarations = false;
    output, ok := generate_bindings(options, log_results = false);
    assert(ok);
    defer free_buffers(*output);
    assert(context.generator == outer);
    text := builder_to_string(*output);
    defer free(text.data);
    assert(contains(text, "INNER_NUMBER :: cast(s32) 91;"));
    assert(contains(text, "Inner_Record"));
    assert(!contains(text, "Operation_Record"));
}
