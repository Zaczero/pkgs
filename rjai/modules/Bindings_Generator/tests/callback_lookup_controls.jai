#import "Basic";
#load "module.jai";

callback_count: s64;
visitor_count: s64;
callback_arguments: [1] *Declaration;
callback_function: *Function;
callback_function_type: *Function_Type;

main :: () {
    callback_use_captures_products_before_dependency_visitors();
    c_type_use_classification_and_record_owner_survive_operation_cleanup();
    retained_lookup_statuses_are_distinct();
    marked_direct_function_form_is_rejected_for_callable_emission();
    captured_function_use_rejects_a_late_unsupported_form();
    default_lookup_rejects_unpublished_alias();
    print("callback and retained lookup controls passed");
}

initialize_lookup_generation :: (operation: *Generator_State, generator: *Generator, allocator: Allocator) {
    operation.generator = generator;
    operation.allocator = allocator;
    operation.info.allocator = allocator;
    operation.parse.by_usr.allocator = allocator;
    operation.parse.by_c_name.allocator = allocator;
    operation.parse.placed.allocator = allocator;
    operation.parse.claimed_comments.allocator = allocator;
    operation.parse.source_types.allocator = allocator;
    operation.parse.source_types.rows.allocator = allocator;
    operation.library_symbols.allocator = allocator;
    operation.owned_strings.allocator = allocator;
    operation.cursor_lists.allocator = allocator;
    operation.parse.macros.allocator = allocator;
    operation.output.allocator = allocator;
    operation.emitted_types.allocator = allocator;
    operation.prepared_records.allocator = allocator;
    operation.c_integer_profile.char_bits = 8;
    operation.c_integer_profile.pointer_width = 64;
    operation.c_integer_profile.pointer_alignment = 8;
    operation.success = true;
}

initialize_lookup_bindings :: (bindings: *Current_Bindings, allocator: Allocator) {
    bindings.allocator = allocator;
    bindings.by_name.allocator = allocator;
    bindings.by_declaration.allocator = allocator;
    bindings.rows.allocator = allocator;
}

c_type_use_classification_and_record_owner_survive_operation_cleanup :: () {
    generator: Generator;
    generator.global_scope.members.allocator = context.allocator;
    defer array_free(generator.global_scope.members);

    record: Struct;
    record.kind = .STRUCT;
    record.name = "Opaque_Record";
    record.output_name = "Opaque_Record";
    self_type: CType;
    self_type.type_of_struct = *record;
    self_type.size = 16;
    self_type.alignment = 8;
    self_type.unsupported_spelling = "nominal nonordinary record";
    record.type = *self_type;
    array_add(*generator.global_scope.members, cast(*Declaration) *record);

    generation: Generator_State;
    initialize_lookup_generation(*generation, *generator, context.allocator);
    assert(register_declaration(
        *generation, cast(*Declaration) *record,
    ) != null);
    bindings: Current_Bindings;
    initialize_lookup_bindings(*bindings, context.allocator);
    built := current_bindings_build(
        *bindings, generator.global_scope.members, context.allocator,
        *generator,
    );
    assert(built.succeeded);

    opaque: CType;
    opaque.size = 16;
    opaque.alignment = 16;
    opaque.unsupported_spelling = "arbitrary opaque form";
    opaque_other: CType;
    opaque_other.size = 16;
    opaque_other.alignment = 16;
    opaque_other.unsupported_spelling = "different diagnostic spelling";
    pointer: CType;
    pointer.size = 8;
    pointer.alignment = 8;
    pointer.pointer_to = *opaque;
    pointer_other: CType;
    pointer_other.size = 8;
    pointer_other.alignment = 8;
    pointer_other.pointer_to = *opaque_other;

    layout := classify_c_type(
        *generation, *bindings, *opaque, .OBJECT_STORAGE,
    );
    opaque_pointee := classify_c_type(
        *generation, *bindings, *opaque, .OBJECT_POINTEE,
    );
    required_value := classify_c_type(
        *generation, *bindings, *opaque, .C_PARAMETER,
    );
    assert(layout.representation == .LAYOUT_STORAGE);
    assert(opaque_pointee.representation == .OPAQUE_POINTEE);
    assert(required_value.representation == .UNSUPPORTED_REQUIRED);
    assert(
        classify_c_type(
            *generation, *bindings, *opaque_other, .C_PARAMETER,
        ).representation == required_value.representation,
        "diagnostic spelling contents changed type admission",
    );
    opaque_product := capture_emitted_c_type_product(*generation, *opaque);
    opaque_other_product := capture_emitted_c_type_product(
        *generation, *opaque_other,
    );
    assert(emitted_c_type_products_match(
        opaque_product, opaque_other_product, context.allocator,
    ), "diagnostic spelling is not emitted type identity");
    ordinary_opaque_shape: CType;
    ordinary_opaque_shape.size = 16;
    ordinary_opaque_shape.alignment = 16;
    ordinary_product := capture_emitted_c_type_product(
        *generation, *ordinary_opaque_shape,
    );
    assert(!emitted_c_type_products_match(
        opaque_product, ordinary_product, context.allocator,
    ), "unsupported-form presence remains part of emitted type identity");
    assert(classify_c_type(
        *generation, *bindings, *pointer, .C_PARAMETER,
    ).representation == .VALUE_ABI);
    assert(classify_c_type(
        *generation, *bindings, *pointer_other, .C_PARAMETER,
    ).representation == .VALUE_ABI);

    generator.type_def_void = new_graph_object(*generation, CType);
    generator.type_def_void.size = 0;
    function_type := new_graph_object(*generation, Function_Type);
    function_type.return_type = generator.type_def_void;
    prototype := new_graph_object(*generation, CType);
    prototype.type_of_function = function_type;
    unprototyped := new_graph_object(*generation, CType);
    unprototyped.type_of_function = function_type;
    unprototyped.unsupported_spelling = "unprototyped form";
    assert(classify_c_type(
        *generation, *bindings, prototype, .CALLABLE,
    ).representation == .VALUE_ABI);
    assert(classify_c_type(
        *generation, *bindings, unprototyped, .CALLABLE,
    ).representation == .UNSUPPORTED_REQUIRED);
    direct_function_builder: String_Builder;
    direct_function_builder.allocator = context.allocator;
    defer free_buffers(*direct_function_builder);
    direct_function_context := context;
    direct_function_context.generator = *generator;
    push_context direct_function_context {
        print_type_to_builder(
            *direct_function_builder, unprototyped,
        );
    }
    assert(
        direct_function_builder.failed,
        "an unsupported direct function form must not print as a callable",
    );
    prototype_pointer: CType;
    prototype_pointer.size = 8;
    prototype_pointer.alignment = 8;
    prototype_pointer.pointer_to = prototype;
    unprototyped_pointer: CType;
    unprototyped_pointer.size = 8;
    unprototyped_pointer.alignment = 8;
    unprototyped_pointer.pointer_to = unprototyped;
    assert(classify_c_type(
        *generation, *bindings, *prototype_pointer, .C_PARAMETER,
    ).representation == .VALUE_ABI);
    assert(classify_c_type(
        *generation, *bindings, *unprototyped_pointer, .C_PARAMETER,
    ).representation == .UNSUPPORTED_REQUIRED);
    pointer_to_unprototyped_pointer: CType;
    pointer_to_unprototyped_pointer.size = 8;
    pointer_to_unprototyped_pointer.alignment = 8;
    pointer_to_unprototyped_pointer.pointer_to = *unprototyped_pointer;
    assert(classify_c_type(
        *generation, *bindings, *pointer_to_unprototyped_pointer, .C_PARAMETER,
    ).representation == .VALUE_ABI);
    block_pointer: CType;
    block_pointer.size = 8;
    block_pointer.alignment = 8;
    block_pointer.pointer_to = unprototyped;
    block_pointer.unsupported_spelling = "unsupported block pointer";
    assert(classify_c_type(
        *generation, *bindings, *block_pointer, .C_PARAMETER,
    ).representation == .UNSUPPORTED_REQUIRED);
    pointer_to_block_pointer: CType;
    pointer_to_block_pointer.size = 8;
    pointer_to_block_pointer.alignment = 8;
    pointer_to_block_pointer.pointer_to = *block_pointer;
    assert(classify_c_type(
        *generation, *bindings, *pointer_to_block_pointer, .C_PARAMETER,
    ).representation == .VALUE_ABI);
    record_pointer: CType;
    record_pointer.size = 8;
    record_pointer.alignment = 8;
    record_pointer.pointer_to = record.type;
    assert(classify_c_type(
        *generation, *bindings, *record_pointer, .C_PARAMETER,
    ).representation == .VALUE_ABI);
    assert(classify_c_type(
        *generation, *bindings, record.type, .C_PARAMETER,
    ).representation == .UNSUPPORTED_REQUIRED);
    record_product := capture_emitted_c_type_product(
        *generation, record.type,
    );
    same_owner_type: CType;
    same_owner_type = record.type.*;
    same_owner_product := capture_emitted_c_type_product(
        *generation, *same_owner_type,
    );
    assert(emitted_c_type_products_match(
        record_product, same_owner_product, context.allocator,
    ));
    other_record: Struct;
    other_record.kind = .STRUCT;
    other_record.name = "Other_Opaque_Record";
    other_record.output_name = other_record.name;
    other_record_type: CType;
    other_record_type.type_of_struct = *other_record;
    other_record_type.size = self_type.size;
    other_record_type.alignment = self_type.alignment;
    other_record_type.unsupported_spelling = self_type.unsupported_spelling;
    other_record.type = *other_record_type;
    assert(register_declaration(
        *generation, cast(*Declaration) *other_record,
    ) != null);
    other_record_product := capture_emitted_c_type_product(
        *generation, *other_record_type,
    );
    assert(!emitted_c_type_products_match(
        record_product, other_record_product, context.allocator,
    ), "nominal owner identity is distinct from marker spelling and layout");

    retained_layout_representation := layout.representation;
    retained_pointee_representation := opaque_pointee.representation;
    retained_value_reason := required_value.reason;
    current_bindings_dispose(*bindings);
    release_generation_operation(*generation);
    assert(retained_layout_representation == .LAYOUT_STORAGE);
    assert(retained_pointee_representation == .OPAQUE_POINTEE);
    assert(retained_value_reason == .UNSUPPORTED_FORM);

    printer_context := context;
    printer_context.generator = *generator;
    push_context printer_context {
        opaque_pointer_builder: String_Builder;
        opaque_pointer_builder.allocator = context.allocator;
        defer free_buffers(*opaque_pointer_builder);
        print_type_to_builder(*opaque_pointer_builder, *pointer);
        opaque_pointer_text := builder_to_string(*opaque_pointer_builder);
        defer free(opaque_pointer_text.data);
        assert(!opaque_pointer_builder.failed);
        assert(contains(opaque_pointer_text, "*void /* arbitrary opaque form */"));

        record_pointer_builder: String_Builder;
        record_pointer_builder.allocator = context.allocator;
        defer free_buffers(*record_pointer_builder);
        print_type_to_builder(*record_pointer_builder, *record_pointer);
        record_pointer_text := builder_to_string(*record_pointer_builder);
        defer free(record_pointer_text.data);
        assert(!record_pointer_builder.failed);
        assert(contains(record_pointer_text, "*Opaque_Record"));

        opaque_storage_builder: String_Builder;
        opaque_storage_builder.allocator = context.allocator;
        defer free_buffers(*opaque_storage_builder);
        print_type_to_builder(*opaque_storage_builder, *opaque);
        assert(
            opaque_storage_builder.failed,
            "aligned opaque storage is printable only through a layout owner",
        );
    }
}

marked_direct_function_form_is_rejected_for_callable_emission :: () {
    generator: Generator;
    generation: Generator_State;
    initialize_lookup_generation(*generation, *generator, context.allocator);
    defer release_generation_operation(*generation);

    void_type := new_graph_object(*generation, CType);
    assert(void_type != null);
    void_type.size = 0;
    void_type.alignment = 1;
    generator.type_def_void = void_type;

    function_type := new_graph_object(*generation, Function_Type);
    assert(function_type != null);
    function_type.return_type = void_type;
    direct_type := new_graph_object(*generation, CType);
    assert(direct_type != null);
    direct_type.size = 1;
    direct_type.alignment = 1;
    direct_type.type_of_function = function_type;
    direct_type.unsupported_spelling = "unprototyped direct function";
    function := new_graph_object(*generation, Function);
    assert(function != null);
    function.name = "unprototyped_direct";
    function.output_name = function.name;
    function.type = direct_type;

    use: Function_Emission_Use;
    use.mode = .FOREIGN_DECLARATION;
    use.function_name = function.name;
    arguments: [] Function_Emission_Argument;
    assert(!require_function_emission_types(
        *generation, null, function, use, arguments,
    ));
    assert(!generation.success);
}

captured_function_use_rejects_a_late_unsupported_form :: () {
    generator: Generator;
    generator.global_scope.members.allocator = context.allocator;
    defer array_free(generator.global_scope.members);

    void_type: CType;
    void_type.size = 0;
    void_type.alignment = 1;
    function_type: Function_Type;
    function_type.return_type = *void_type;
    function_type.arguments.allocator = context.allocator;
    defer array_free(function_type.arguments);
    function_type_form: CType;
    function_type_form.type_of_function = *function_type;
    function_type_form.size = 1;
    function_type_form.alignment = 1;
    function: Function;
    function.kind = .FUNCTION;
    function.name = "captured_callable";
    generator.type_def_void = *void_type;
    generator.libraries.allocator = context.allocator;
    defer array_free(generator.libraries);
    array_add(*generator.libraries, .{filename = "libcallback", identifier = "callback_library"});
    function.library_index = 0;
    function.output_name = function.name;
    function.foreign_name = function.name;
    function.type = *function_type_form;
    array_add(*generator.global_scope.members, cast(*Declaration) *function);

    generation: Generator_State;
    initialize_lookup_generation(*generation, *generator, context.allocator);
    defer release_generation_operation(*generation);
    assert(register_declaration(
        *generation, cast(*Declaration) *function,
    ) != null);

    bindings: Current_Bindings;
    initialize_lookup_bindings(*bindings, context.allocator);
    defer current_bindings_dispose(*bindings);
    assert(current_bindings_build(
        *bindings, generator.global_scope.members, context.allocator,
        *generator,
    ).succeeded);
    selected_arguments: [..] *Declaration;
    selected_arguments.allocator = context.allocator;
    defer array_free(selected_arguments);
    accepted, selected_use := function_arguments(
        *generation, *function, .FOREIGN_DECLARATION,
        *selected_arguments, *bindings,
    );
    assert(accepted && generation.success);

    function_type_form.unsupported_spelling = "late unsupported callable form";
    snapshot := info_of(
        *generation, cast(*Declaration) *function,
    ).prepared_function_emission;
    assert(!validate_captured_function_use(
        *generation, *bindings, *function, snapshot, selected_use.value,
    ));
    assert(!generation.success);
}

callback_use_captures_products_before_dependency_visitors :: () {
    generator: Generator;
    generator.options.visitor = count_test_visitor;
    generator.options.get_func_args_for_printing = return_test_arguments;
    generator.global_scope.members.allocator = context.allocator;
    defer array_free(generator.global_scope.members);
    generator.libraries.allocator = context.allocator;
    defer array_free(generator.libraries);
    callback_library: Generator_Library;
    callback_library.filename = "libcallback";
    callback_library.identifier = "callback_library";
    array_add(*generator.libraries, callback_library);

    void_type: CType;
    void_type.size = 0;
    generator.type_def_void = *void_type;
    argument_type: CType;
    argument_type.size = 4;
    argument_type.alignment = 4;
    argument_type.number_flags = ._32BIT | .SIGNED;
    generator.type_def_s32 = *argument_type;
    argument: Declaration;
    argument.kind = .DECLARATION;
    argument.type = *argument_type;
    function_type: Function_Type;
    function_type.return_type = *void_type;
    function_type.arguments.allocator = context.allocator;
    defer array_free(function_type.arguments);
    array_add(*function_type.arguments, *argument);
    function_type_pointer := *function_type;
    function_type_value: CType;
    function_type_value.type_of_function = function_type_pointer;
    function: Function;
    function.kind = .FUNCTION;
    function.name = "callback_owner";
    function.output_name = "callback_output";
    function.foreign_name = "callback_foreign";
    function.library_index = 0;
    function.type = *function_type_value;
    array_add(*generator.global_scope.members, cast(*Declaration) *function);
    callback_function = *function;
    callback_function_type = *function_type;

    success_generation: Generator_State;
    initialize_lookup_generation(*success_generation, *generator, context.allocator);
    defer release_generation_operation(*success_generation);
    assert(register_declaration(*success_generation, cast(*Declaration) *function) != null);

    selected_success: [..] *Declaration;
    selected_success.allocator = context.allocator;
    defer array_free(selected_success);
    success_bindings: Current_Bindings;
    initialize_lookup_bindings(*success_bindings, context.allocator);
    defer current_bindings_dispose(*success_bindings);
    callback_count = 0;
    visitor_count = 0;
    accepted, selected_use_index := function_arguments(
        *success_generation, *function, .FOREIGN_DECLARATION,
        *selected_success, *success_bindings,
    );
    assert(accepted && success_generation.success);
    assert(callback_count == 1 && visitor_count == 2);
    assert(selected_success.count == 1 && selected_success[0] == *argument);
    assert(selected_success[0].output_name == "visitor_mutated_argument");
    generator.libraries[0].identifier = "callback_library_after_selection";
    function_info := info_of(*success_generation, cast(*Declaration) *function);
    assert(function_info != null && function_info.prepared_function_emission != null);
    snapshot := function_info.prepared_function_emission;
    assert(selected_use_index.owner == snapshot);
    assert(snapshot.function_uses.count == 1);
    assert(selected_use_index.value >= 0
        && selected_use_index.value < snapshot.function_uses.count);
    selected_use := snapshot.function_uses[selected_use_index.value];
    assert(selected_use.mode == .FOREIGN_DECLARATION);
    assert(selected_use.function_name == "callback_owner");
    assert(selected_use.output_name == "callback_output");
    assert(selected_use.foreign_name == "callback_foreign");
    assert(selected_use.library_identifier == "callback_library");
    assert(function.output_name == "visitor_mutated_function");
    assert(selected_use.function_type_form.kind == .FUNCTION);
    function_form := selected_use.function_type_form.data.function;
    assert((function_form.flags & .VARIADIC) != .VARIADIC);
    assert(function_form.arguments.count == 1);
    assert(function_form.return_type.kind == .VOID);
    assert(function_form.arguments[0].type.kind == .NUMBER);
    assert(function_form.arguments[0].type.size == 4);
    assert(function_form.arguments[0].output_name == "unknown0");
    equivalent_arguments: [..] Function_Emission_Argument;
    equivalent_arguments.allocator = context.allocator;
    defer array_free(equivalent_arguments);
    equivalent_argument: Function_Emission_Argument;
    equivalent_argument.declaration = *argument;
    array_add(*equivalent_arguments, equivalent_argument);
    equivalent_function_type := function_type;
    equivalent_function_type.flags &= ~Function_Type.Function_Type_Flags.VARIADIC;
    equivalent_form := capture_function_emission_type_form(
        *success_generation, *equivalent_function_type,
        .FOREIGN_DECLARATION, equivalent_arguments,
    );
    assert(emitted_c_type_products_match(
        selected_use.function_type_form, equivalent_form, context.allocator,
    ));
    different_argument_type := argument_type;
    different_argument_type.number_flags = ._32BIT;
    different_argument_declaration := argument;
    different_argument_declaration.type = *different_argument_type;
    different_arguments: [..] Function_Emission_Argument;
    different_arguments.allocator = context.allocator;
    defer array_free(different_arguments);
    different_argument: Function_Emission_Argument;
    different_argument.declaration = *different_argument_declaration;
    array_add(*different_arguments, different_argument);
    different_form := capture_function_emission_type_form(
        *success_generation, *equivalent_function_type,
        .FOREIGN_DECLARATION, different_arguments,
    );
    assert(!emitted_c_type_products_match(
        selected_use.function_type_form, different_form, context.allocator,
    ));
    captured_arguments := function_emission_arguments(
        *success_generation, selected_use_index,
    );
    assert(captured_arguments.count == 1);
    assert(captured_arguments[0].declaration == *argument);
    assert(captured_arguments[0].output_name == "");
    callback_arguments[0] = null;
    callback_argument = null;
    callback_function = null;
    callback_function_type = null;
}

count_test_visitor :: (declaration: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    visitor_count += 1;
    if declaration == callback_argument {
        declaration.output_name = "visitor_mutated_argument";
        callback_arguments[0] = null;
        callback_function.output_name = "visitor_mutated_function";
        callback_function_type.flags |= .VARIADIC;
    }
    return .RECURSE;
}

callback_argument: *Declaration;

return_test_arguments :: (function: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration {
    callback_count += 1;
    callback_arguments[0] = type.arguments[0];
    callback_argument = type.arguments[0];
    return callback_arguments;
}

retained_lookup_statuses_are_distinct :: () {
    generator: Generator;
    generator.global_scope.members.allocator = context.allocator;
    defer array_free(generator.global_scope.members);

    allocator := context.allocator;
    present := make_lookup_typedef("Present_Count", ._32BIT, 4, allocator);
    defer free_lookup_typedef(present, allocator);
    hidden := make_lookup_typedef("Hidden_Count", ._16BIT, 2, allocator);
    defer free_lookup_typedef(hidden, allocator);
    hidden.decl_flags |= .OMIT_FROM_OUTPUT;
    marked := make_lookup_typedef("Marked_Storage", ._64BIT, 8, allocator);
    defer free_lookup_typedef(marked, allocator);
    marked.type.unsupported_spelling = "opaque layout-only type";
    duplicate_a := make_lookup_typedef("Duplicate_Count", ._32BIT, 4, allocator);
    defer free_lookup_typedef(duplicate_a, allocator);
    duplicate_b := make_lookup_typedef("Duplicate_Count", ._16BIT, 2, allocator);
    defer free_lookup_typedef(duplicate_b, allocator);
    cycle_a: Declaration;
    cycle_a.kind = .MACRO_DEFINITION;
    cycle_a.name = "Cycle_A";
    cycle_a.output_name = "Cycle_A";
    cycle_b: Declaration;
    cycle_b.kind = .MACRO_DEFINITION;
    cycle_b.name = "Cycle_B";
    cycle_b.output_name = "Cycle_B";
    cycle_a_identifier: Identifier;
    cycle_a_identifier.kind = .IDENTIFIER;
    cycle_a_identifier.name = "Cycle_B";
    cycle_a_identifier.declaration = *cycle_b;
    cycle_a.expression = cast(*Expression) *cycle_a_identifier;
    cycle_b_identifier: Identifier;
    cycle_b_identifier.kind = .IDENTIFIER;
    cycle_b_identifier.name = "Cycle_A";
    cycle_b_identifier.declaration = *cycle_a;
    cycle_b.expression = cast(*Expression) *cycle_b_identifier;

    for .[cast(*Declaration) present, cast(*Declaration) hidden,
          cast(*Declaration) marked,
          cast(*Declaration) duplicate_a, cast(*Declaration) duplicate_b,
          *cycle_a, *cycle_b] {
        array_add(*generator.global_scope.members, it);
    }

    batch: Current_Bindings;
    initialize_lookup_bindings(*batch, allocator);
    defer current_bindings_dispose(*batch);
    built := current_bindings_build(*batch, generator.global_scope.members, allocator, *generator);
    assert(built.succeeded);
    assert(current_bindings_resolve_type(*batch, "Present_Count").status == .FOUND);
    assert(current_bindings_resolve_type(*batch, "Missing_Count").status == .ABSENT);
    assert(current_bindings_resolve_type(*batch, "Hidden_Count").status == .BLOCKED);
    assert(current_bindings_resolve_type(*batch, "Marked_Storage").status == .FOUND);
    assert(current_bindings_resolve_type(*batch, "Duplicate_Count").status == .AMBIGUOUS);
    assert(current_bindings_resolve_type(*batch, "Cycle_A").status == .MALFORMED);
    assert_retained_cast_fails(*generator, "Missing_Count");
    assert_retained_cast_fails(*generator, "Hidden_Count");
    assert_retained_cast_fails(*generator, "Marked_Storage");
    assert_retained_cast_fails(*generator, "Duplicate_Count");
    assert_retained_cast_fails(*generator, "Cycle_A");
}

assert_retained_cast_fails :: (generator: *Generator, name: string) {
    literal: Literal;
    literal.literal_kind = .INTEGER;
    literal.raw_value = "41";
    type_cast: Type_Cast;
    type_cast.kind = .TYPE_CAST;
    type_cast.type_name = name;
    type_cast.operand = cast(*Expression) *literal;
    builder: String_Builder;
    builder.allocator = context.allocator;
    defer free_buffers(*builder);
    printer_context := context;
    printer_context.generator = generator;
    push_context printer_context {
        print_expression(*builder, cast(*Expression) *type_cast);
    }
    assert(builder.failed && builder_string_length(*builder) == 0);
}

free_lookup_typedef :: (typedef: *Typedef, allocator: Allocator) {
    if !typedef return;
    if typedef.type free(typedef.type, allocator);
    free(typedef, allocator);
}

make_lookup_typedef :: (name: string, flags: Number_Flags, bytes: s64, allocator: Allocator) -> *Typedef {
    typedef := New(Typedef, allocator = allocator);
    if !typedef {
        assert(typedef != null, "could not allocate the fixture typedef");
        return null;
    }
    typedef.kind = .TYPEDEF;
    typedef.name = name;
    typedef.output_name = name;
    type := New(CType, allocator = allocator);
    if !type {
        free(typedef, allocator);
        assert(type != null, "could not allocate the fixture CType");
        return null;
    }
    type.number_flags = flags;
    type.size = bytes;
    type.alignment = bytes;
    typedef.type = type;
    return typedef;
}

default_lookup_rejects_unpublished_alias :: () {
    generator: Generator;
    generator.global_scope.members.allocator = context.allocator;
    defer array_free(generator.global_scope.members);
    allocator := context.allocator;
    present := make_lookup_typedef("Present_Count", ._32BIT, 4, allocator);
    defer free_lookup_typedef(present, allocator);
    rejected_alias: Declaration;
    rejected_alias.kind = .MACRO_DEFINITION;
    rejected_alias.name = "Rejected_Type_Alias";
    rejected_alias.output_name = "Rejected_Type_Alias";
    alias_target: Identifier;
    alias_target.kind = .IDENTIFIER;
    alias_target.name = "Present_Count";
    alias_target.declaration = cast(*Declaration) present;
    rejected_alias.expression = cast(*Expression) *alias_target;
    array_add(*generator.global_scope.members, cast(*Declaration) present);
    array_add(*generator.global_scope.members, *rejected_alias);

    generation: Generator_State;
    initialize_lookup_generation(*generation, *generator, allocator);
    defer release_generation_operation(*generation);
    macro_info := register_declaration(*generation, *rejected_alias);
    assert(macro_info != null);
    macro_info.macro_publication = .REJECTED;
    function: Declaration;
    function.kind = .FUNCTION;
    function.name = "required_default";
    assert(register_declaration(*generation, *function) != null);
    argument: Declaration;
    argument.kind = .DECLARATION;
    literal: Literal;
    literal.literal_kind = .INTEGER;
    literal.raw_value = "13";
    type_cast: Type_Cast;
    type_cast.kind = .TYPE_CAST;
    type_cast.type_name = "Rejected_Type_Alias";
    type_cast.operand = cast(*Expression) *literal;
    argument.expression = cast(*Expression) *type_cast;
    arguments: [..] *Declaration;
    arguments.allocator = generation.allocator;
    defer array_free(arguments);
    array_add(*arguments, *argument);

    bindings: Current_Bindings;
    initialize_lookup_bindings(*bindings, allocator);
    defer current_bindings_dispose(*bindings);
    built := current_bindings_build(*bindings, generator.global_scope.members, allocator, *generator);
    assert(built.succeeded);
    accepted := validate_default_casts(*generation, *bindings, arguments, *function, macros_prepared = true);
    assert(!accepted && !generation.success);
}
