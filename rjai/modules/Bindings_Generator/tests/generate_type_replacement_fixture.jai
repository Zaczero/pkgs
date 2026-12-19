#import "Basic";
#import "String";
#import "File";
#import "Bindings_Generator";

Type_Replacement_Cast_Mode :: enum {
    VALID_ALIAS;
    OMITTED_ALIAS;
    AMBIGUOUS_ALIAS;
    MALFORMED_ALIAS;
}

replacement_enum: *Enum;
replacement_record_field: *Declaration;
replacement_generator: *Generator;
replacement_cast_mode: Type_Replacement_Cast_Mode;
replacement_alias_retyped: bool;
replacement_array_path_checked: bool;
replacement_adjusted_path_checked: bool;
replacement_matrix_path_checked: bool;
replacement_callback_path_checked: bool;
replacement_fixed_record_path: *CType;

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    array_add(*options.libraries, .{filename = "libtype_replacement"});
    array_add(*options.library_search_paths, "lib");
    array_add(*options.source_files, "include/type_replacement.h");
    options.visitor = visitor;
    options.get_func_args_for_printing = get_replacement_arguments;
    options.will_print_bindings = retype_record_field;
    replacement_cast_mode = .VALID_ALIAS;
    replacement_alias_retyped = false;
    replacement_array_path_checked = false;
    replacement_adjusted_path_checked = false;
    replacement_matrix_path_checked = false;
    replacement_callback_path_checked = false;
    output, success := generate_bindings(options, log_results = false);
    assert(success);
    retained_field_type := replacement_record_field.type;
    canonical_s32 := replacement_generator.type_def_s32;
    assert(retained_field_type.type_of_enum == replacement_enum);
    assert(replacement_enum.type == canonical_s32 && canonical_s32.type_of_enum == null);
    change_type_to_enum(replacement_record_field, replacement_enum);
    assert(replacement_record_field.type != retained_field_type);
    assert(replacement_record_field.type.type_of_enum == replacement_enum);
    assert(retained_field_type.type_of_enum == replacement_enum);
    assert(replacement_enum.type == canonical_s32 && canonical_s32.type_of_enum == null);
    text := builder_to_string(*output);
    defer free(text.data);
    assert(contains(text, "cast(Replacement_Mode_Alias) 29"));
    assert(replacement_array_path_checked);
    assert(replacement_adjusted_path_checked && replacement_matrix_path_checked);
    assert(replacement_callback_path_checked);
    assert(contains(text, "values: *[3] Replacement_Mode"));
    assert(contains(text, "replacement_array_stride :: (arrays: *[3] Replacement_Mode"));
    assert(contains(text, "replacement_adjusted_stride :: (adjusted: *Replacement_Mode"));
    assert(contains(text, "replacement_matrix_stride :: (matrix: *[3] Replacement_Mode"));
    assert(contains(text, "replacement_typedef_stride :: (typed_values: *Replacement_Mode"));
    assert(contains(text, "replacement_qualified_stride :: (qualified: *Replacement_Mode"));
    assert(contains(text, "fixed_values: [3] s32"));
    assert(replacement_fixed_record_path.array_num_elements == 3);
    assert(replacement_fixed_record_path.array_element_type == replacement_generator.type_def_s32);
    assert(replacement_generator.type_def_s32.number_flags == (Number_Flags._32BIT | .SIGNED));
    assert(replacement_generator.type_def_s32.type_of_enum == null);
    written := write_entire_file("generated.jai", text);
    assert(written);
    free_buffers(*output);

    replacement_cast_mode = .OMITTED_ALIAS;
    replacement_alias_retyped = false;
    omitted_output, accepted := generate_bindings(options, log_results = false);
    assert(!accepted && builder_string_length(*omitted_output) == 0);
    free_buffers(*omitted_output);

    replacement_cast_mode = .AMBIGUOUS_ALIAS;
    replacement_alias_retyped = false;
    ambiguous_output, ambiguous_accepted := generate_bindings(options, log_results = false);
    assert(!ambiguous_accepted && builder_string_length(*ambiguous_output) == 0);
    free_buffers(*ambiguous_output);

    replacement_cast_mode = .MALFORMED_ALIAS;
    replacement_alias_retyped = false;
    malformed_output, malformed_accepted := generate_bindings(options, log_results = false);
    assert(!malformed_accepted && builder_string_length(*malformed_output) == 0);
    free_buffers(*malformed_output);

    print("type replacement cast controls passed\n");
}

visitor :: (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .ENUM && decl.name == "Replacement_Mode" {
        replacement_enum = cast(*Enum) decl;
        replacement_generator = context.generator;
    }
    if decl.kind == .DECLARATION && parent_decl && parent_decl.kind == .ENUM
        && parent_decl.name == "Replacement_Mode"
        && decl.name == "REPLACEMENT_MODE_READY"
    {
        decl.output_name = "READY";
    }
    if decl.kind == .DECLARATION && parent_decl && parent_decl.kind == .ENUM
        && parent_decl.name == "Replacement_Mode"
        && decl.name == "REPLACEMENT_MODE_WAITING"
    {
        decl.output_name = "WAITING";
    }
    if decl.kind == .STRUCT && decl.name == "Replacement_Record" {
        record := cast(*Struct) decl;
        replacement_record_field = record.declarations[0];
        replacement_fixed_record_path = record.declarations[1].type;
        assert(replacement_fixed_record_path.array_element_type == context.generator.type_def_s32);
        assert(replacement_fixed_record_path.pointer_to == null);
        assert(replacement_fixed_record_path.array_num_elements == 3);
        assert(replacement_fixed_record_path.size == 12 && replacement_fixed_record_path.alignment == 4);
    }
    if decl.kind == .TYPEDEF && decl.name == "Replacement_Array_Callback" {
        callback := find_underlying_type(decl.type);
        assert(callback.pointer_to && callback.pointer_to.type_of_function);
        argument := callback.pointer_to.type_of_function.arguments[0].type;
        assert(argument.pointer_to == context.generator.type_def_s32);
        assert(argument.pointer_to.array_element_type == null);
        assert(argument.size == 8 && argument.alignment == 8);
        replacement_callback_path_checked = true;
    }
    if decl.kind == .DECLARATION && parent_decl && parent_decl.kind == .FUNCTION
        && parent_decl.name == "replacement_value"
    {
        change_type_to_enum(decl, "Replacement_Mode");
    }
    return .RECURSE;
}

get_replacement_arguments :: (
    func: *Function,
    type: *Function_Type,
    mode: Arg_Print_Mode
) -> [] *Declaration {
    if func.name == "replacement_alias_value" && mode == .FOREIGN_DECLARATION {
        if !replacement_alias_retyped {
            change_type_to_enum(type.arguments[0], replacement_enum);
            replacement_alias_retyped = true;
        }
        if !type.arguments[0].expression {
            default_cast := replacement_default_cast("Replacement_Mode_Alias", 29);
            assert(default_cast != null);
            type.arguments[0].expression = default_cast;
        }
    }
    if mode == .FOREIGN_DECLARATION
        && (func.name == "replacement_array_value"
            || func.name == "replacement_array_stride"
            || func.name == "replacement_matrix_stride")
    {
        original_pointer := type.arguments[0].type;
        assert(original_pointer && original_pointer.pointer_to);
        original_array := original_pointer.pointer_to;
        original_leaf := original_array.array_element_type;
        assert(original_array.array_num_elements == 3);
        assert(original_pointer.size == 8 && original_pointer.alignment == 8);
        assert(original_array.size == 12 && original_array.alignment == 4);
        assert(original_leaf == replacement_generator.type_def_s32);

        change_type_to_enum(type.arguments[0], replacement_enum);
        replacement_pointer := type.arguments[0].type;
        assert(replacement_pointer != original_pointer && replacement_pointer.pointer_to);
        replacement_array := replacement_pointer.pointer_to;
        replacement_leaf := replacement_array.array_element_type;
        assert(replacement_array != original_array && replacement_leaf != original_leaf);
        assert(replacement_array.array_num_elements == 3);
        assert(replacement_pointer.size == 8 && replacement_pointer.alignment == 8);
        assert(replacement_array.size == 12 && replacement_array.alignment == 4);
        assert(replacement_leaf.type_of_enum == replacement_enum);
        assert(original_pointer.pointer_to == original_array);
        assert(original_array.array_element_type == original_leaf);
        assert(original_leaf == replacement_generator.type_def_s32);
        replacement_array_path_checked = true;
        if func.name == "replacement_matrix_stride"
            replacement_matrix_path_checked = true;
    }
    if mode == .FOREIGN_DECLARATION
        && (func.name == "replacement_adjusted_stride"
            || func.name == "replacement_typedef_stride"
            || func.name == "replacement_qualified_stride")
    {
        original_pointer := type.arguments[0].type;
        original_leaf := original_pointer.pointer_to;
        canonical := replacement_generator.type_def_s32;
        qualified := func.name == "replacement_qualified_stride";
        // A qualified int has its own leaf; plain parameters share the canonical int.
        assert(!canonical.is_const && original_leaf.is_const == qualified);
        assert((original_leaf != canonical) == qualified);
        assert(original_leaf.number_flags == canonical.number_flags);
        assert(original_leaf.size == canonical.size && original_leaf.alignment == canonical.alignment);
        assert(original_pointer.array_element_type == null);
        assert(original_leaf.array_element_type == null);
        assert(original_pointer.size == 8 && original_pointer.alignment == 8);
        change_type_to_enum(type.arguments[0], replacement_enum);
        replacement_pointer := type.arguments[0].type;
        assert(replacement_pointer != original_pointer);
        assert(replacement_pointer.pointer_to != original_leaf);
        assert(replacement_pointer.pointer_to.type_of_enum == replacement_enum);
        assert(replacement_pointer.pointer_to.array_element_type == null);
        assert(replacement_pointer.size == 8 && replacement_pointer.alignment == 8);
        assert(replacement_pointer.pointer_to.is_const == qualified);
        assert(original_pointer.pointer_to == original_leaf && original_leaf.is_const == qualified);
        assert(original_leaf.type_of_enum == null && original_leaf.number_flags == canonical.number_flags);
        assert(!canonical.is_const);
        replacement_adjusted_path_checked = true;
    }
    return type.arguments;
}

retype_record_field :: () {
    change_type_to_enum(replacement_record_field, replacement_enum);

    alias := New(Typedef);
    assert(alias != null);
    alias.kind = .TYPEDEF;
    alias.name = "Replacement_Mode_Alias";
    alias.output_name = "Replacement_Mode_Alias";
    alias.type = New(CType);
    assert(alias.type != null);
    alias.type.type_of_enum = replacement_enum;
    alias.type.size = replacement_enum.type.size;
    alias.type.alignment = replacement_enum.type.alignment;
    if replacement_cast_mode == .OMITTED_ALIAS {
        alias.decl_flags |= .OMIT_FROM_OUTPUT;
    } else if replacement_cast_mode == .MALFORMED_ALIAS {
        alias.type.unsupported_spelling = "opaque alias type";
    }
    array_add(*replacement_generator.global_scope.members, cast(*Declaration) alias);

    if replacement_cast_mode == .AMBIGUOUS_ALIAS {
        duplicate := New(Typedef);
        assert(duplicate != null);
        duplicate.kind = .TYPEDEF;
        duplicate.name = "Replacement_Mode_Alias";
        duplicate.output_name = "Replacement_Mode_Alias_Duplicate";
        duplicate.type = New(CType);
        assert(duplicate.type != null);
        duplicate.type.number_flags = ._16BIT;
        duplicate.type.size = 2;
        duplicate.type.alignment = 2;
        array_add(*replacement_generator.global_scope.members, cast(*Declaration) duplicate);
    }
}

replacement_default_cast :: (type_name: string, value: s64) -> *Expression {
    literal := New(Literal);
    if !literal return null;
    literal.kind = .LITERAL;
    literal.literal_kind = .INTEGER;
    literal.raw_value = tprint("%", value);
    type_cast := New(Type_Cast);
    if !type_cast {
        free(literal);
        return null;
    }
    type_cast.kind = .TYPE_CAST;
    type_cast.type_name = type_name;
    type_cast.operand = cast(*Expression) literal;
    return cast(*Expression) type_cast;
}
