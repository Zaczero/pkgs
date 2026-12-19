// Exercises C cast selection, retained defaults, and callback-selected uses.
#import "Basic";
#import "String";
#import "File";
#import "Bindings_Generator";

retained_generator: *Generator;
retained_function: *Function;
other_count: *Declaration;
base_count: *Declaration;
synthetic_type_alias: *Declaration;
mutated_type: *Declaration;
value_changed_type: *Declaration;
cycle_type: *Declaration;
cycle_cast: *Declaration;
replacement_enum: *Enum;
replacement_enum_value: *Declaration;
late_visits: s64;
argument_calls: s64;
reject_late: bool;
reject_ambiguous_default: bool;
invalidate_earlier: bool;
late_count: *Declaration;
argument_scratch: [2] *Declaration;
detached_callback_argument: *Declaration;
inner_name_arguments: [2] *Declaration;
replacement_inserted: bool;
add_duplicate_owner: bool;
mutate_reference_field: bool;
mutated_reference_field: *Declaration;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.libraries, .{filename = "libcast_fixture"});
    array_add(*options.library_search_paths, "lib");
    options.generate_compile_time_struct_checks = false;
    options.log_unsupported = true;
    options.strip_flags = 0;
    array_add(*options.source_files, "include/cast_fixture.h");
    array_add(*options.source_files, "include/cast_fixture_cpp.hpp");
    array_add(*options.system_include_paths, "system");
    array_add(*options.system_types_to_include, "Selected_Only");
    array_add(*options.system_types_to_include, "System_Count", "System_Size", "System_Pointer", "size_t");
    options.visitor = visit_cast_fixture;
    options.will_print_bindings = mutate_cast_aliases;
    options.get_func_args_for_printing = late_arguments;
    detached_callback_argument = New(Declaration);
    assert(detached_callback_argument != null);
    detached_callback_argument.kind = .DECLARATION;
    detached_callback_argument.name = "detached_callback_value";
    inner_name_arguments[0] = New(Declaration);
    inner_name_arguments[1] = New(Declaration);
    assert(inner_name_arguments[0] != null && inner_name_arguments[1] != null);
    inner_name_arguments[0].kind = .DECLARATION;
    inner_name_arguments[0].name = "inner_value";
    inner_name_arguments[0].output_name = "visitor_selected_value";
    inner_name_arguments[1].kind = .DECLARATION;
    inner_name_arguments[1].name = "inner_ordinary";
    inner_name_arguments[1].output_name = "ordinary";
    assert(!inner_name_arguments[0].type && !inner_name_arguments[1].type);
    replacement_inserted = false;
    add_duplicate_owner = false;
    invalidate_earlier = false;
    reject_late = false;
    reject_ambiguous_default = false;
    late_visits = 0;
    argument_calls = 0;
    output, ok := generate_bindings(options, log_results = false);
    assert(ok);
    defer free_buffers(*output);
    assert(late_visits == 1 && argument_calls == 4);
    assert(retained_generator && retained_function);
    push_context context {
        context.generator = retained_generator;
        builder: String_Builder;
        defer free_buffers(*builder);
        print_type_to_builder(*builder, retained_function.type);
        text := builder_to_string(*builder);
        defer free(text.data);
        assert(!builder.failed);
        assert(contains(text, "cast(Visited_Late_Count) 37"));
    }
    text := builder_to_string(*output);
    defer free(text.data);
    assert(contains(text, "Visited_Late_Count :: u16;"));
    assert(contains(text, "cast_function_CArguments :: (visitor_selected_value: System_Count = cast(Visited_Late_Count) 37, ordinary: u8)"));
    assert(contains(text, "return cast_function_CArguments(visitor_selected_value, ordinary);"));
    assert(contains(text, "REPLACED_CAST :: cast(Other_Count) 0x1d;"));
    assert(contains(text, "FIX_SYNTHETIC_TYPE_ALIAS :: Base_Count;"));
    assert(contains(text, "SYNTHETIC_ALIAS_CAST :: cast(Base_Count) 61;"));
    assert(contains(text, "CAST_RECORD_POINTER_CAST :: cast(Cast_Record_Pointer_Alias) 0;"));
    assert(contains(text, "CAST_ENUM_POINTER_CAST :: cast(Cast_State_Pointer) 0;"));
    assert(contains(text, "CAST_ENUM_TYPE :: cast(Cast_State) 0x1;"));
    assert(contains(text, "STANDARD_KEYWORD_CAST :: cast(u64) 0x3b;"));
    assert(contains(text, "STANDARD_POINTER_CAST :: cast(*u32) 0;"));
    assert(contains(text, "STANDARD_FLOAT_KEYWORD_CAST :: cast(float32) 0h40200000;"));
    assert(contains(text, "STANDARD_DOUBLE_KEYWORD_CAST :: cast(float64) 0h4012000000000000;"));
    assert(contains(text, "Cast_Bit_Overlap :: struct {"));
    assert(contains(text, "Cast_Bit_Straddling :: struct {"));
    assert(contains(text, "Cast_Bit_Separator :: struct {"));
    assert(contains(text, "__bindings_generator_hidden_0: float64;"));
    assert(contains(text, "get_payload_data :: (fields: *Cast_Flexible_Packet) -> *u8"));
    assert(contains(text, "cast_reference_roundtrip :: (value: *s32) -> s32 #foreign libcast_fixture;"));
    assert(contains(text, "cast_record_reference_roundtrip :: (value: *Cast_Record) -> s32 #foreign libcast_fixture;"));
    assert(contains(text, "Cast_Int_Reference :: *s32;"));
    assert(contains(text, "cast_typedef_reference_roundtrip :: (value: Cast_Int_Reference)"));
    assert(contains(text, "Cast_Forward_Reference :: *Cast_Forward_Reference_Target;"));
    assert(contains(text, "Cast_Forward_Reference_Alias :: Cast_Forward_Reference;"));
    assert(contains(text, "Cast_Forward_Reference_Holder :: struct {"));
    assert(contains(text, "cast_forward_reference_holder_roundtrip :: (value: *Cast_Forward_Reference_Holder"));
    assert(contains(text, "Cast_Aligned_Reference :: *Cast_Aligned_Reference_Object;"));
    assert(contains(text, "cast_aligned_reference_roundtrip :: (value: *Cast_Aligned_Reference_Object)"));
    assert(contains(text, "cast_typedef_aligned_reference_roundtrip :: (value: Cast_Aligned_Reference)"));
    assert(contains(text, "Cast_Reference_Record :: struct {"));
    assert(contains(text, "cast_reference_record_roundtrip :: (value: *Cast_Reference_Record)"));
    assert(contains(text, "cast_pointer_to_array :: (values: *[3] s32, row: size_t, column: size_t) -> s32 #foreign libcast_fixture;"));
    assert(contains(text, "cast_multidimensional_parameter :: (values: *[3] s32, row: size_t, column: size_t) -> s32 #foreign libcast_fixture;"));
    #if OS == .WINDOWS {
        assert(contains(text, "cast_wchar_roundtrip :: (value: u16) -> u16 #foreign libcast_fixture;"));
    } else {
        assert(contains(text, "cast_wchar_roundtrip :: (value: s32) -> s32 #foreign libcast_fixture;"));
    }
    #if OS == .LINUX && CPU == .X64 {
        assert(contains(text, "cast_sysv_roundtrip :: (value: s32) -> s32 #foreign libcast_fixture;"));
    }
    char_signed := contains(text, "STANDARD_CHAR_CAST :: cast(s8) 59;");
    char_unsigned := contains(text, "STANDARD_CHAR_CAST :: cast(u8) 0x3b;");
    assert(char_signed != char_unsigned);
    char_type := ifx char_signed then "s8" else "u8";
    long_type := ifx OS == .WINDOWS then "s32" else "s64";
    assert(contains(text, tprint("STANDARD_LONG_CAST :: cast(%) 61;", long_type)));
    assert(contains(text, tprint("cast_char_roundtrip :: (value: %) -> % #foreign libcast_fixture;", char_type, char_type)));
    assert(contains(text, tprint("cast_long_roundtrip :: (value: %) -> % #foreign libcast_fixture;", long_type, long_type)));
    assert(contains(text, "retained_type :: (value: Captured_Count) -> Captured_Count #foreign libcast_fixture;"));
    assert(contains(text, "System_Count :: u32;"));
    assert(!contains(text, "Ordinary_Only ::"));
    assert(!contains(text, "Late_Hidden ::"));
    assert(!contains(text, "VALUE_CHANGED_CAST ::"));
    assert(!contains(text, "CAST_CYCLE ::"));
    assert(!contains(text, "OMITTED_CAST ::"));
    assert(!contains(text, "OMITTED_POINTER_CAST ::"));
    assert(write_entire_file("generated_cast.jai", text));

    reject_late = true;
    reject_ambiguous_default = false;
    replacement_inserted = false;
    add_duplicate_owner = false;
    late_visits = 0;
    argument_calls = 0;
    failed, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && argument_calls == 1);
    assert(builder_string_length(*failed) == 0);
    free_buffers(*failed);

    reject_late = false;
    reject_ambiguous_default = false;
    invalidate_earlier = true;
    replacement_inserted = false;
    add_duplicate_owner = false;
    late_visits = 0;
    argument_calls = 0;
    changed, unchanged := generate_bindings(options, log_results = false);
    assert(!unchanged && argument_calls == 4 && late_visits == 1);
    assert(builder_string_length(*changed) == 0);
    free_buffers(*changed);

    invalidate_earlier = false;
    reject_ambiguous_default = false;
    replacement_inserted = false;
    add_duplicate_owner = true;
    duplicate, duplicate_accepted := generate_bindings(options, log_results = false);
    assert(duplicate_accepted);
    duplicate_text := builder_to_string(*duplicate);
    defer free(duplicate_text.data);
    assert(!contains(duplicate_text, "REPLACED_CAST ::"));
    assert(!contains(duplicate_text, "MUTATED_CAST ::"));
    assert(contains(duplicate_text, "SYNTHETIC_ALIAS_CAST :: cast(Base_Count) 61;"));
    free_buffers(*duplicate);

    replacement_inserted = false;
    reject_ambiguous_default = true;
    late_visits = 0;
    argument_calls = 0;
    required_ambiguous, required_accepted := generate_bindings(options, log_results = false);
    assert(!required_accepted && argument_calls == 1);
    assert(builder_string_length(*required_ambiguous) == 0);
    free_buffers(*required_ambiguous);

    reject_ambiguous_default = false;
    reject_late = false;
    invalidate_earlier = false;
    mutate_reference_field = true;
    mutated_reference_field = null;
    options.will_print_bindings = null;
    options.get_func_args_for_printing = null;
    mutated_output, mutation_accepted := generate_bindings(options, log_results = false);
    mutate_reference_field = false;
    options.will_print_bindings = mutate_cast_aliases;
    options.get_func_args_for_printing = late_arguments;
    assert(mutation_accepted && mutated_reference_field);
    mutated_text := builder_to_string(*mutated_output);
    defer free(mutated_text.data);
    assert(
        mutated_reference_storage_line_is_valid(mutated_text),
        tprint(
            "visitor-mutated C++ reference field did not emit an aligned eight-byte storage slot:\n%",
            mutated_text,
        ),
    );
    assert(write_entire_file(
        "generated_cast_mutated_reference.jai", mutated_text,
    ));
    free_buffers(*mutated_output);
}

mutated_reference_storage_line_is_valid :: (source: string) -> bool {
    lines := line_split(source, skip_empty = true);
    defer array_free(lines);
    in_target_record := false;
    for lines {
        if !in_target_record {
            if find_index_from_left(it, "Cast_Reference_Record :: struct") >= 0
                in_target_record = true;
            continue;
        }
        if find_index_from_left(it, "}") >= 0 return false;
        if !mutated_reference_storage_line_matches(it) continue;
        return true;
    }
    return false;
}

mutated_reference_storage_line_matches :: (line: string) -> bool {
    cursor := find_index_from_left(line, "direct:");
    if cursor < 0 return false;
    cursor += "direct:".count;
    skip_reference_storage_whitespace(line, *cursor);
    if cursor >= line.count || line[cursor] != #char "[" return false;
    cursor += 1;
    skip_reference_storage_whitespace(line, *cursor);

    extent: s64;
    extent_digits := 0;
    while cursor < line.count
        && line[cursor] >= #char "0" && line[cursor] <= #char "9"
    {
        extent = extent * 10 + cast(s64) (line[cursor] - #char "0");
        extent_digits += 1;
        cursor += 1;
    }
    if extent_digits == 0 || extent != 8 return false;
    skip_reference_storage_whitespace(line, *cursor);
    if cursor >= line.count || line[cursor] != #char "]" return false;
    cursor += 1;
    skip_reference_storage_whitespace(line, *cursor);
    if cursor + 2 > line.count || line[cursor] != #char "u"
        || line[cursor + 1] != #char "8"
    {
        return false;
    }
    cursor += 2;
    skip_reference_storage_whitespace(line, *cursor);
    if cursor >= line.count || line[cursor] != #char "#" return false;
    cursor += 1;
    if cursor + 5 > line.count return false;
    for 0..4 if line[cursor + it] != "align"[it] return false;
    cursor += 5;
    skip_reference_storage_whitespace(line, *cursor);
    if cursor >= line.count || line[cursor] != #char "8" return false;
    cursor += 1;
    skip_reference_storage_whitespace(line, *cursor);
    return cursor < line.count && line[cursor] == #char ";";
}

skip_reference_storage_whitespace :: (line: string, cursor: *s64) {
    while cursor.* < line.count
        && (line[cursor.*] == #char " " || line[cursor.*] == 9
            || line[cursor.*] == 13)
    {
        cursor.* += 1;
    }
}

visit_cast_fixture :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    retained_generator = context.generator;
    if mutate_reference_field && parent
        && parent.name == "Cast_Reference_Record" && decl.name == "direct"
    {
        mutated_reference_field = decl;
        decl.type = retained_generator.type_def_s32;
    }
    if parent && parent.name == "Cast_Omitted_Double" && decl.name == "hidden"
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
    if decl.name == "Other_Count" other_count = decl;
    if decl.kind == .TYPEDEF && decl.name == "Base_Count" base_count = decl;
    if decl.kind == .MACRO_DEFINITION && decl.name == "FIX_SYNTHETIC_TYPE_ALIAS" synthetic_type_alias = decl;
    if decl.name == "MUTATED_TYPE" mutated_type = decl;
    if decl.name == "VALUE_CHANGED_TYPE" value_changed_type = decl;
    if decl.name == "CAST_CYCLE_TYPE" cycle_type = decl;
    if decl.name == "CAST_CYCLE" cycle_cast = decl;
    if decl.kind == .ENUM && decl.name == "Replacement_Status" replacement_enum = cast(*Enum) decl;
    if decl.parent && decl.parent.kind == .ENUM && decl.parent.name == "Replacement_Status" && decl.name == "REPLACEMENT_STATUS_OLD" replacement_enum_value = decl;
    if decl.name == "Hidden_Count" || decl.name == "Hidden_Record" || decl.name == "Late_Hidden" {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if decl.name == "Late_Count" {
        late_count = decl;
        late_visits += 1;
        decl.output_name = "Visited_Late_Count";
        assert(retained_function != null);
        retained_function.type.type_of_function.arguments[0].output_name = "visitor_selected_value";
        argument_scratch[0] = retained_function.type.type_of_function.arguments[1];
        argument_scratch[1] = retained_function.type.type_of_function.arguments[0];
    }
    if decl.name == "cast_function" {
        retained_function = cast(*Function) decl;
        decl.decl_flags |= .NEEDS_ARGUMENT_WRAPPER;
    }
    return .RECURSE;
}

mutate_cast_aliases :: () {
    assert(other_count && base_count && synthetic_type_alias && mutated_type && value_changed_type && cycle_type && cycle_cast && replacement_enum && replacement_enum_value);
    alias := New(Identifier);
    alias.kind = .IDENTIFIER;
    alias.name = "Other_Count";
    alias.declaration = other_count;
    mutated_type.expression = alias;
    literal := New(Literal);
    literal.literal_kind = .INTEGER;
    literal.raw_value = "41";
    value_changed_type.expression = literal;
    cycle := New(Identifier);
    cycle.kind = .IDENTIFIER;
    cycle.name = "CAST_CYCLE";
    cycle.declaration = cycle_cast;
    cycle_type.expression = cycle;
    synthetic_type := New(Identifier);
    assert(synthetic_type != null);
    synthetic_type.kind = .IDENTIFIER;
    synthetic_type.name = "VISITOR_SELECTED_TYPE";
    synthetic_type.declaration = base_count;
    synthetic_type_alias.expression = cast(*Expression) synthetic_type;
    if !replacement_inserted {
        members := *retained_generator.global_scope.members;
        removed := array_ordered_remove_by_value(members, other_count);
        assert(removed == 1);
        replacement := New(Typedef);
        assert(replacement != null);
        replacement.kind = .TYPEDEF;
        replacement.name = "Other_Count";
        replacement.output_name = "Other_Count";
        other_count.name = "Retired_Other_Count";
        other_count.output_name = "Retired_Other_Count";
        replacement_type := New(CType);
        assert(replacement_type != null);
        replacement_type.number_flags = ._16BIT;
        replacement_type.size = 2;
        replacement_type.alignment = 2;
        replacement.type = replacement_type;
        array_add(*retained_generator.global_scope.members, cast(*Declaration) replacement);
        (cast(*Identifier) mutated_type.expression).declaration = cast(*Declaration) replacement;
        replacement_inserted = true;
    }
    removed := array_ordered_remove_by_value(*replacement_enum.enumerates, replacement_enum_value);
    assert(removed == 1);
    replacement_value := New(Declaration);
    assert(replacement_value != null);
    replacement_value.kind = .DECLARATION;
    replacement_value.name = "REPLACEMENT_STATUS_OLD";
    replacement_value.output_name = replacement_enum_value.output_name;
    replacement_value.parent = cast(*Declaration) replacement_enum;
    replacement_value.type = replacement_enum_value.type;
    replacement_literal := New(Literal);
    assert(replacement_literal != null);
    replacement_literal.literal_kind = .INTEGER;
    replacement_literal.raw_value = "9";
    replacement_value.expression = cast(*Expression) replacement_literal;
    array_add(*replacement_enum.enumerates, replacement_value);
    if add_duplicate_owner {
        duplicate := New(Typedef);
        assert(duplicate != null);
        duplicate.kind = .TYPEDEF;
        duplicate.name = "Other_Count";
        duplicate.output_name = "Other_Count_Duplicate";
        duplicate.type = New(CType);
        assert(duplicate.type != null);
        duplicate.type.number_flags = ._8BIT;
        duplicate.type.size = 1;
        duplicate.type.alignment = 1;
        array_add(*retained_generator.global_scope.members, cast(*Declaration) duplicate);
    }
}

late_arguments :: (function: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration {
    tracked := function.name == "cast_function"
        || function.name == "selected_function";
    if !tracked return array_view(type.arguments, 0, type.arguments.count);
    argument_calls += 1;
    if invalidate_earlier && function.name == "selected_function" {
        assert(late_count != null);
        late_count.output_name = "Changed_After_Default";
    }
    if function.name == "cast_function"
        && mode == .INNER_WRAPPER_CALL
    {
        inner_name_arguments[0].parent = cast(*Declaration) function;
        inner_name_arguments[1].parent = cast(*Declaration) function;
        argument_scratch[0] = inner_name_arguments[0];
        argument_scratch[1] = inner_name_arguments[1];
        return array_view(argument_scratch, 0, 2);
    }
    if function.name == "cast_function"
        && mode == .FOREIGN_DECLARATION
    {
        detached_callback_argument.parent = cast(*Declaration) function;
        detached_callback_argument.type = type.arguments[0].type;
        detached_callback_argument.output_name = inner_name_arguments[0].output_name;
        assert(
            detached_callback_argument != type.arguments[0]
                && detached_callback_argument != type.arguments[1],
        );
        literal := New(Literal);
        assert(literal != null);
        literal.kind = .LITERAL;
        literal.literal_kind = .INTEGER;
        literal.raw_value = "37";
        type_cast := New(Type_Cast);
        assert(type_cast != null);
        type_cast.kind = .TYPE_CAST;
        type_cast.type_name = ifx reject_late then "Late_Hidden"
            else if reject_ambiguous_default then "Other_Count"
            else "Late_Count";
        type_cast.operand = cast(*Expression) literal;
        detached_callback_argument.expression = cast(*Expression) type_cast;
        // Keep the same default on the public function graph for post-operation printing.
        type.arguments[0].expression = detached_callback_argument.expression;
        argument_scratch[0] = detached_callback_argument;
        argument_scratch[1] = type.arguments[1];
        return array_view(argument_scratch, 0, 2);
    }
    // The next callback reuses this borrowed descriptor storage.
    for * argument_scratch it.* = null;
    assert(type.arguments.count <= argument_scratch.count);
    for type.arguments argument_scratch[it_index] = it;
    return array_view(argument_scratch, 0, type.arguments.count);
}
