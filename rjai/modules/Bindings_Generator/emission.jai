// Owns point-in-time function selections returned by argument callbacks.
// Callback arrays are borrowed, so each selection is copied before dependency
// preparation can invoke another visitor.
#scope_module

Function_Emission_Argument :: struct {
    declaration: *Declaration;
    name: string;
    output_name: string;
    expression: *Expression;
    expression_snapshot: *Expression_Snapshot;
    source_context: C_Source_Context;
    source_value: C_Integer_Result;
    source_signature: string;
    source_type_owner_name: string;
    prepared_default_raw: string;
    has_source_value: bool;
    has_source_constructor: bool;
    reference_default: bool;
    external_start: s64;
    external_count: s64;
}

Function_Emission_External :: struct {
    declaration: *Declaration;
    source_context: C_Source_Context;
    name: string;
    output_name: string;
    kind: C_Kind;
    flags: Declaration_Flags;
    parent: *Declaration;
    parent_kind: C_Kind;
    parent_name: string;
    parent_output_name: string;
    parent_flags: Declaration_Flags;
    parent_enum_anonymous: bool;
    type_form: *Emitted_C_Type;
    enum_signature: string;
    has_expression: bool;
    expression_snapshot: *Expression_Snapshot;
    has_scalar: bool;
    scalar: C_Integer_Result;
}

Function_Emission_Use :: struct {
    mode: Arg_Print_Mode;
    function_name: string;
    output_name: string;
    foreign_name: string;
    decl_flags: Declaration_Flags;
    library_identifier: string;
    printf_wrapper: bool;
    reference_wrapper: bool;
    has_unsupported_callable_form: bool;
    function_type_form: *Emitted_C_Type;
    argument_start: s64;
    argument_count: s64;
}

Prepared_Function_Emission :: struct {
    function: *Function;
    text: string;
    function_uses: [..] Function_Emission_Use;
    use_arguments: [..] Function_Emission_Argument;
    external_definitions: [..] Function_Emission_External;
    type_owners: [..] Function_Type_Owner_Snapshot;
}

Function_Emission_Use_Index :: struct {
    owner: *Prepared_Function_Emission;
    value: s64;
}

library_identifier :: (generation: *Generator_State, declaration: *Declaration) -> string {
    generator := generation.generator;
    if declaration.library_index >= 0
        && declaration.library_index < generator.libraries.count
    {
        identifier := generator.libraries[declaration.library_index].identifier;
        if identifier return identifier;
    }
    report_error(generation, "Bindings_Generator: no foreign library resolved for symbol % (line %). Configure libraries and their search paths, or strip unknown symbols.", declaration.foreign_name, declaration.location.line);
    return "";
}

function_emission_argument_name :: (
    generation: *Generator_State,
    name: string,
    output_name: string,
    index: s64,
) -> string {
    if output_name return output_name;
    if name return name;
    return format_operation_string(generation, "unknown%", index);
}

function_emission_decl_flags :: (
    function: *Function,
    mode: Arg_Print_Mode,
) -> Declaration_Flags {
    if !function return 0;
    if mode == .FOREIGN_DECLARATION
        return function.decl_flags & (
            Declaration_Flags.NEEDS_PRINTF_WRAPPER
            | .NEEDS_ARGUMENT_WRAPPER | .OMIT_FROM_OUTPUT
        );
    return function.decl_flags & (
        Declaration_Flags.NEEDS_ARGUMENT_WRAPPER | .OMIT_FROM_OUTPUT
    );
}

function_emission_printf_wrapper :: (
    generation: *Generator_State,
    function_type_flags: Function_Type.Function_Type_Flags,
    arguments: [] Function_Emission_Argument,
    declaration_flags: Declaration_Flags,
) -> bool {
    requested := (declaration_flags & .NEEDS_PRINTF_WRAPPER) != 0;
    if generation.generator.options.generate_printf_wrappers
        && function_type_flags & .VARIADIC && arguments.count
    {
        last := arguments[arguments.count - 1].declaration;
        if last && last.type && is_char_pointer_type(last.type.*)
            requested = true;
    }
    if requested {
        valid_format_form := (function_type_flags & .VARIADIC) != 0
            && arguments.count > 0;
        if valid_format_form {
            last := arguments[arguments.count - 1].declaration;
            valid_format_form = last && last.type
                && is_char_pointer_type(last.type.*);
        }
        if !valid_format_form {
            report_error(
                generation,
                "Bindings_Generator: printf wrapper requires a variadic C function with a final character pointer argument.",
            );
            return false;
        }
    }
    return requested;
}

capture_function_emission_type_form :: (
    generation: *Generator_State,
    function_type: *Function_Type,
    mode: Arg_Print_Mode,
    arguments: [] Function_Emission_Argument,
) -> *Emitted_C_Type {
    if mode == .INNER_WRAPPER_CALL return null;
    records: Prepared_C_Record_Builder;
    if !initialize_prepared_c_record_builder(*records, generation) {
        report_error(generation, "Bindings_Generator: could not initialize selected function record preparation.");
        return null;
    }
    defer dispose_prepared_c_record_builder(*records);
    if !function_type.return_type
        || !prepare_c_value_type_dependencies(*records, function_type.return_type)
    {
        if generation.success
            report_error(generation, "Bindings_Generator: selected function return type is incomplete.");
        return null;
    }
    for row: arguments {
        if !row.declaration || !row.declaration.type {
            report_error(generation, "Bindings_Generator: selected function argument % has no type.", row.name);
            return null;
        }
        if !prepare_c_value_type_dependencies(
            *records, row.declaration.type,
        ) return null;
    }
    types: Emitted_C_Type_Builder;
    if !initialize_emitted_c_type_builder(
        *types, generation, *records.by_record,
    ) {
        report_error(generation, "Bindings_Generator: could not initialize selected function type capture.");
        return null;
    }
    defer dispose_emitted_c_type_builder(*types);

    signature: Emitted_C_Function_Type;
    if mode == .FOREIGN_DECLARATION
        signature.flags = function_type.flags & .VARIADIC;
    signature.return_type = emitted_c_type_from_graph(
        *types, function_type.return_type,
    );
    signature.arguments.allocator = generation.allocator;
    if !generation.success || !signature.return_type return null;
    for *row, index: arguments {
        argument_type_form := emitted_c_type_from_graph(
            *types, row.declaration.type,
        );
        if !generation.success || !argument_type_form return null;
        argument: Emitted_C_Function_Argument;
        argument.source = row.declaration;
        argument.name = "";
        argument.output_name = function_emission_argument_name(
            generation, row.name, row.output_name, index,
        );
        argument.type = argument_type_form;
        if !generation.success return null;
        array_add(*signature.arguments, argument);
    }

    form := New(Emitted_C_Type, allocator = generation.allocator);
    if !form {
        report_error(generation, "Bindings_Generator: could not allocate a selected function signature form.");
        array_free(signature.arguments);
        return null;
    }
    form.kind = .FUNCTION;
    form.data.function = signature;
    array_add(*generation.emitted_types, form);
    return ifx generation.success then form else null;
}

capture_emitted_c_type_product :: (
    generation: *Generator_State,
    source: *CType,
) -> *Emitted_C_Type {
    if !generation.success || !source return null;
    records: Prepared_C_Record_Builder;
    if !initialize_prepared_c_record_builder(*records, generation) {
        report_error(generation, "Bindings_Generator: could not initialize selected type preparation.");
        return null;
    }
    defer dispose_prepared_c_record_builder(*records);
    if !prepare_c_value_type_dependencies(*records, source) return null;
    types: Emitted_C_Type_Builder;
    if !initialize_emitted_c_type_builder(
        *types, generation, *records.by_record,
    ) {
        report_error(generation, "Bindings_Generator: could not initialize selected type capture.");
        return null;
    }
    defer dispose_emitted_c_type_builder(*types);
    return emitted_c_type_from_graph(*types, source);
}

capture_function_c_default :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    argument: *Declaration,
    row: *Function_Emission_Argument,
) -> bool {
    argument_info := info_of(generation, argument);
    if !argument_info || !argument_info.has_source_input
        || is_null_cursor(argument_info.source_initializer_cursor)
        || !source_projection_matches(
            generation, argument_info, argument.expression,
        )
    {
        return generation.success;
    }
    if argument_info.source_constructor {
        projection, reason := cpp_constructor_projection(generation, bindings, argument, argument_info, *row.source_signature);
        if !projection {
            report_error(generation, "Bindings_Generator: cannot capture C++ default %: %.", argument.name, reason);
            return false;
        }
        if projection != argument.expression {
            if !record_source_projection(generation, argument_info, projection) return false;
            argument.expression = projection;
            row.expression = projection;
        }
        row.has_source_constructor = true;
        return true;
    }
    source_value := evaluate_c_source_initializer(
        generation, argument, bindings,
    );
    if !generation.success return false;
    if source_value.status != .VALUE {
        report_error(
            generation,
            "Bindings_Generator: captured C default % has no current prepared value: %.",
            argument.name, source_value.reason,
        );
        return false;
    }
    source_value = c_convert_source_initializer(
        generation, bindings, argument,
        argument_info.source_initializer_cursor, source_value,
        row.source_context,
    );
    if !generation.success || source_value.status != .VALUE {
        if generation.success
            report_error(
                generation,
                "Bindings_Generator: captured C default % does not fit its formal type: %.",
                argument.name, source_value.reason,
            );
        return false;
    }
    row.source_value = source_value;
    row.source_signature = copy_operation_string(
        generation, source_value.source_signature,
    );
    row.prepared_default_raw = c_source_value_jai_expression(
        generation, source_value, source_value.parsed_demand, bindings,
    );
    source_owner := c_source_value_type_owner(source_value);
    if source_owner {
        row.source_type_owner_name = copy_operation_string(
            generation, source_owner.output_name,
        );
    }
    if !generation.success || !row.prepared_default_raw {
        if generation.success
            report_error(
                generation,
                "Bindings_Generator: captured C default % has no Jai rendering.",
                argument.name,
            );
        return false;
    }
    row.has_source_value = true;
    return true;
}

prepared_function_emission_for :: (
    generation: *Generator_State,
    function: *Function,
) -> *Prepared_Function_Emission {
    if !generation.success || !function return null;
    info := info_of(generation, cast(*Declaration) function);
    if !info return null;
    snapshot := info.prepared_function_emission;
    if snapshot return snapshot;

    snapshot = New(Prepared_Function_Emission, allocator = generation.allocator);
    if !snapshot {
        report_error(generation, "Bindings_Generator: could not allocate captured function emission.");
        return null;
    }
    snapshot.function = function;
    snapshot.function_uses.allocator = generation.allocator;
    snapshot.use_arguments.allocator = generation.allocator;
    snapshot.external_definitions.allocator = generation.allocator;
    snapshot.type_owners.allocator = generation.allocator;
    if !generation.success {
        free(snapshot, generation.allocator);
        return null;
    }
    info.prepared_function_emission = snapshot;
    return snapshot;
}

capture_function_emission_use :: (
    generation: *Generator_State,
    function: *Function,
    function_type: *Function_Type,
    mode: Arg_Print_Mode,
    arguments: [] *Declaration,
    bindings: *Current_Bindings,
) -> Function_Emission_Use_Index {
    if !generation.success return .{};
    snapshot := prepared_function_emission_for(
        generation, function,
    );
    if !snapshot return .{};
    function_info := info_of(generation, cast(*Declaration) function);
    if !function_info return .{};
    if !function.type || !function_type.return_type {
        report_error(
            generation,
            "Bindings_Generator: selected function % has no complete source signature.",
            function.name,
        );
        return .{};
    }
    use: Function_Emission_Use;
    use.mode = mode;
    use.function_name = copy_operation_string(generation, function.name);
    use.output_name = copy_operation_string(generation, function.output_name);
    if mode == .FOREIGN_DECLARATION
        use.foreign_name = copy_operation_string(generation, function.foreign_name);
    use.decl_flags = function_emission_decl_flags(function, mode);
    if function.type && function.type.unsupported_spelling
        use.has_unsupported_callable_form = true;
    if mode == .FOREIGN_DECLARATION {
        use.library_identifier = copy_operation_string(
            generation, library_identifier(generation, cast(*Declaration) function),
        );
    }
    use.argument_start = snapshot.use_arguments.count;
    if !generation.success return .{};

    for argument: arguments {
        if !argument {
            report_error(
                generation,
                "Bindings_Generator: argument callback for % selected a null declaration.",
                use.function_name,
            );
            discard_function_emission_arguments(
                snapshot, use.argument_start,
            );
            return .{};
        }
        row: Function_Emission_Argument;
        row.declaration = argument;
        row.name = copy_operation_string(generation, argument.name);
        row.output_name = copy_operation_string(generation, argument.output_name);
        row.expression = argument.expression;
        argument_info := info_of(generation, argument);
        row.source_context = ifx argument_info then argument_info.source_context
            else function_info.source_context;
        if mode == .FOREIGN_DECLARATION && argument.expression {
            if !capture_function_c_default(
                generation, bindings, argument, *row,
            ) {
                discard_function_emission_arguments(
                    snapshot, use.argument_start,
                );
                return .{};
            }
            row.expression_snapshot = capture_expression_snapshot(
                generation, argument.expression, track_identifier_owners = true,
            );
            if argument_info && argument_info.source_constructor
                && argument_info.source_type.kind == .LValueReference && argument.expression.kind == .STRUCT_LITERAL
            {
                row.reference_default = true;
                use.reference_wrapper = true;
            }
            row.external_start, row.external_count, external_ok :=
                capture_external_definitions(
                    generation, bindings, argument.expression, snapshot,
                    row.expression_snapshot, row.source_context,
                );
            if !external_ok {
                release_expression_snapshot(row.expression_snapshot);
                discard_function_emission_arguments(
                    snapshot, use.argument_start,
                );
                return .{};
            }
            if !capture_callback_type_casts(
                generation, bindings, argument.expression, row.source_context,
                snapshot,
            ) {
                release_expression_snapshot(row.expression_snapshot);
                discard_function_emission_arguments(
                    snapshot, use.argument_start,
                );
                return .{};
            }
        }
        if !generation.success {
            release_expression_snapshot(row.expression_snapshot);
            discard_function_emission_arguments(
                snapshot, use.argument_start,
            );
            return .{};
        }
        array_add(*snapshot.use_arguments, row);
    }
    use.argument_count = snapshot.use_arguments.count - use.argument_start;
    selected_arguments := array_view(
        snapshot.use_arguments, use.argument_start, use.argument_count,
    );
    if mode == .FOREIGN_DECLARATION {
        if use.reference_wrapper && (function_type.flags & .VARIADIC || use.decl_flags & .NEEDS_ARGUMENT_WRAPPER) {
            report_error(generation, "Bindings_Generator: C++ reference defaults in % cannot be forwarded through variadics or custom argument wrappers.", use.function_name);
            discard_function_emission_arguments(snapshot, use.argument_start);
            return .{};
        }
        use.printf_wrapper = function_emission_printf_wrapper(
            generation, function_type.flags, selected_arguments,
            use.decl_flags,
        );
        if !generation.success {
            discard_function_emission_arguments(snapshot, use.argument_start);
            return .{};
        }
    }
    use.function_type_form = capture_function_emission_type_form(
        generation, function_type, mode, selected_arguments,
    );
    if mode != .INNER_WRAPPER_CALL {
        if !generation.success || !use.function_type_form {
            discard_function_emission_arguments(snapshot, use.argument_start);
            return .{};
        }
    }
    if !generation.success {
        discard_function_emission_arguments(snapshot, use.argument_start);
        return .{};
    }
    index := snapshot.function_uses.count;
    array_add(*snapshot.function_uses, use);
    return Function_Emission_Use_Index.{owner = snapshot, value = index};
}

function_emission_arguments :: (
    generation: *Generator_State,
    selected_use: Function_Emission_Use_Index,
) -> [] Function_Emission_Argument {
    snapshot := selected_use.owner;
    if !snapshot || selected_use.value < 0
        || selected_use.value >= snapshot.function_uses.count
    {
        if generation.success
            report_error(generation, "Bindings_Generator: selected function use has no owning emission payload.");
        return .[];
    }
    use := snapshot.function_uses[selected_use.value];
    if use.argument_start < 0 || use.argument_count < 0
        || use.argument_start > snapshot.use_arguments.count
        || use.argument_count > snapshot.use_arguments.count - use.argument_start
    {
        if generation.success
            report_error(generation, "Bindings_Generator: captured function argument range is invalid.");
        return .[];
    }
    return array_view(
        snapshot.use_arguments, use.argument_start, use.argument_count,
    );
}

discard_function_emission_arguments :: (
    snapshot: *Prepared_Function_Emission,
    start: s64,
) {
    if !snapshot return;
    for index: start..snapshot.use_arguments.count - 1 {
        release_expression_snapshot(
            snapshot.use_arguments[index].expression_snapshot,
        );
    }
    snapshot.use_arguments.count = start;
}

release_prepared_function_emission :: (
    snapshot: *Prepared_Function_Emission,
    allocator: Allocator,
) {
    if !snapshot return;
    for snapshot.use_arguments release_expression_snapshot(it.expression_snapshot);
    for snapshot.external_definitions release_expression_snapshot(it.expression_snapshot);
    array_free(snapshot.function_uses);
    array_free(snapshot.use_arguments);
    array_free(snapshot.external_definitions);
    array_free(snapshot.type_owners);
    free(snapshot, allocator);
}
