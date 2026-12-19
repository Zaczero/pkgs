#import "Basic";
#load "module.jai";

Source_Demand_Visitor_Action :: enum {
    NONE;
    TYPED_EDIT;
    NONSCALAR_EDIT;
}

source_demand_visitor_action: Source_Demand_Visitor_Action;

main :: () {
    source_demand_owner_controls();
    source_demand_profile_controls();
    source_demand_runtime_cache_controls();

    source_demand_visitor_action = .NONE;
    if !generate_source_demand_case(
        "include/source_demand_revision.hpp",
        "demand_no_edit.jai",
        use_visitor = false,
    ) exit(1);

    source_demand_visitor_action = .TYPED_EDIT;
    if !generate_source_demand_case(
        "include/source_demand_revision.hpp",
        "demand_typed_edit.jai",
        use_visitor = true,
    ) exit(1);

    if !generate_source_demand_case(
        "include/source_demand_compound.h",
        "demand_compound.jai",
        use_visitor = true,
    ) exit(1);

    source_demand_visitor_action = .NONSCALAR_EDIT;
    if !generate_source_demand_case(
        "include/source_demand_nonscalar.hpp",
        "demand_nonscalar_edit.jai",
        use_visitor = true,
    ) exit(1);
    print("post-visitor source demand revisions passed\n");
}

source_demand_runtime_cache_controls :: () {
    loaded, error := load_libclang();
    assert(loaded, "%", error);
    generator: Generator;
    generator.options.add_generator_command = false;
    generator.options.generate_library_declarations = false;
    generator.options.generate_compile_time_struct_checks = false;
    array_add(
        *generator.options.source_files,
        "include/source_demand_revision.hpp",
    );
    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    initialize_source_demand_test_generation(*generation);
    defer release_generation_operation(*generation);
    init_generator_types(*generation);
    assert(generation.success);

    caller_context := context;
    push_context,defer_pop caller_context;
    context.generator = *generator;
    assert(parse_source_files(*generation));
    find_libraries(*generation);
    name_declarations(*generation);
    assert(prepare_macro_previews(*generation));

    bindings: Current_Bindings;
    built := current_bindings_build(
        *bindings, generator.global_scope.members,
        generation.allocator, *generator,
    );
    assert(built.succeeded, "%", built.cause);
    defer current_bindings_dispose(*bindings);
    macro := find_by_c_name(*generation, "DEMAND_DERIVED");
    info := ifx macro then info_of(*generation, macro) else null;
    assert(info && info.source_demand);
    original := info.source_demand;
    demand_count := generation.parsed_demands.count;
    value := evaluate_c_macro_integer(*generation, macro, *bindings);
    assert(value.status == .VALUE && value.value.bits == 3);
    assert(value.parsed_demand == original);
    assert(generation.parsed_demands.count == demand_count);

    // Equal inputs stay equal even when a caller changes its display style.
    styled := context;
    styled.print_style.default_format_int.minimum_digits = 6;
    push_context styled {
        replay := evaluate_c_macro_integer(*generation, macro, *bindings);
        assert(replay.parsed_demand == original);
    }

    consumer_context := info.source_context;
    consumer_context.integer_profile = *generation.c_integer_profile;
    consumer_value := evaluate_c_macro_integer(
        *generation, macro, *bindings, consumer_context,
    );
    assert(consumer_value.status == .VALUE && consumer_value.parsed_demand != original);
    assert(info.source_demand == original);
    consumer_context.source_charset_utf8_override = !consumer_context.source_charset_utf8_override;
    different_policy := evaluate_c_macro_integer(*generation, macro, *bindings, consumer_context);
    assert(different_policy.status == .VALUE && different_policy.value.bits == consumer_value.value.bits);
    assert(different_policy.source_signature != consumer_value.source_signature);
    assert(info.source_demand == original);

    source_demand_literal_controls(*generation, *bindings, info.source_context);

    // Replaying a closed literal must not retain fresh signatures per pass.
    base := find_by_c_name(*generation, "DEMAND_BASE");
    base_info := info_of(*generation, base);
    retained := generation.owned_strings.count;
    unchanged := evaluate_c_macro_integer(*generation, base, *bindings);
    assert(unchanged.status == .VALUE && unchanged.value.bits == 2);
    assert(unchanged.parsed_demand && unchanged.parsed_demand == base_info.source_demand);
    assert(generation.owned_strings.count == retained);

    // The same scope, declaration, expression and bindings need not mean the
    // same input. A dependent that expanded to literals must still follow it.
    (cast(*Literal) base.expression).raw_value = "cast(u32) 5";
    edited := evaluate_c_macro_integer(*generation, base, *bindings);
    assert(edited.status == .VALUE && edited.value.bits == 5 && !base_info.source_demand);
    derived := evaluate_c_macro_integer(*generation, macro, *bindings);
    assert(derived.status == .VALUE && derived.value.bits == 6);
    assert(derived.parsed_demand != original);
}

// Even a single literal depends on spelling and source policy, not just bits.
source_demand_literal_controls :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    source: C_Source_Context,
) {
    zero := evaluate_expanded_c_tokens(generation, Macro_Token.[.{kind = .Literal, text = "0u"}], source, bindings);
    assert(zero.status == .VALUE && zero.is_null_pointer_constant && !zero.value.type.is_signed);
    other := evaluate_expanded_c_tokens(
        generation, Macro_Token.[.{kind = .Literal, text = "0x0u"}], source, bindings, cached_demand = zero.parsed_demand,
    );
    assert(other.status == .VALUE && other.is_null_pointer_constant);
    assert(other.source_signature != zero.source_signature);
    // C++ does not treat every zero-valued integer expression as null.
    character := evaluate_expanded_c_tokens(generation, Macro_Token.[.{kind = .Literal, text = "'\\0'"}], source, bindings);
    assert(character.status == .VALUE && character.value.bits == 0 && !character.is_null_pointer_constant);
    assert(character.parsed_demand.root_is_character);
    boolean := evaluate_expanded_c_tokens(generation, Macro_Token.[.{kind = .Keyword, text = "false"}], source, bindings);
    assert(boolean.status == .VALUE && boolean.value.type.rank == .BOOL && !boolean.is_null_pointer_constant);

    tokens := Macro_Token.[.{kind = .Literal, text = "\"left\\x01\""}, .{kind = .Literal, text = "\"A\\nright\""}];
    string_result := evaluate_expanded_c_tokens(generation, tokens, source, bindings);
    assert(string_result.status == .VALUE && string_result.is_string);
    assert(c_jai_string_literal_expression(generation, string_result.string_value) == "\"left\\x01\\x41\\nright\"");
    tokens[1].text = "u8\"A\"";
    mixed := evaluate_expanded_c_tokens(
        generation, tokens, source, bindings, cached_demand = string_result.parsed_demand,
    );
    assert(mixed.status == .UNSUPPORTED && !mixed.parsed_demand);
    source.source_charset_unknown = true;
    text := evaluate_expanded_c_tokens(generation, Macro_Token.[.{kind = .Literal, text = "\"prefixé\""}], source, bindings);
    assert(text.status == .UNSUPPORTED && !text.parsed_demand);
}

initialize_source_demand_test_generation :: (generation: *Generator_State) {
    allocator := generation.allocator;
    generation.info.allocator = allocator;
    generation.parse.by_usr.allocator = allocator;
    generation.parse.by_c_name.allocator = allocator;
    generation.parse.placed.allocator = allocator;
    generation.parse.claimed_comments.allocator = allocator;
    generation.parse.source_types.allocator = allocator;
    generation.parse.source_types.by_qualified_name.allocator = allocator;
    generation.parse.source_types.by_tag_qualified_name.allocator = allocator;
    generation.parse.source_types.enum_values_by_qualified_name.allocator = allocator;
    generation.parse.source_types.values_by_qualified_name.allocator = allocator;
    generation.parse.macro_definitions.allocator = allocator;
    generation.parse.macro_definition_by_name.allocator = allocator;
    generation.parse.effective_macros.allocator = allocator;
    generation.parse.effective_macro_by_name.allocator = allocator;
    generation.parse.source_tokens.allocator = allocator;
    generation.parse.float_lexical_queries.allocator = allocator;
    generation.parse.float_query_by_token.allocator = allocator;
    generation.parse.source_policy_files.allocator = allocator;
    generation.parse.source_policy_by_file.allocator = allocator;
    generation.output.allocator = allocator;
    generation.library_symbols.allocator = allocator;
    generation.owned_strings.allocator = allocator;
    generation.cursor_lists.allocator = allocator;
    generation.evaluation_sources.allocator = allocator;
    generation.parsed_demands.allocator = allocator;
    generation.private_pointer_types.allocator = allocator;
    generation.emitted_types.allocator = allocator;
    generation.prepared_records.allocator = allocator;
    generation.parse.macros.allocator = allocator;
}

generate_source_demand_case :: (
    header: string,
    output: string,
    use_visitor: bool,
) -> bool {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.log_unsupported = true;
    options.strip_flags = 0;
    array_add(*options.libraries, .{filename = "libfixture", identifier = "fixture"});
    array_add(*options.source_files, header);
    if use_visitor options.visitor = source_demand_visitor;
    return generate_bindings(options, output);
}

source_demand_visitor :: (
    declaration: *Declaration,
    parent: *Declaration,
) -> Declaration_Visit_Result {
    if declaration.kind == .MACRO_DEFINITION && declaration.name == "DEMAND_COMPOUND_EDITED" {
        assert(declaration.expression && declaration.expression.kind == .STRUCT_LITERAL);
        compound := cast(*Struct_Literal) declaration.expression;
        assert(compound.arguments.count == 3);
        (cast(*Literal) compound.arguments[0]).raw_value = "cast(u8) 9";
        return .RECURSE;
    }
    if declaration.kind != .MACRO_DEFINITION || declaration.name != "DEMAND_BASE"
        return .RECURSE;

    if source_demand_visitor_action == .TYPED_EDIT {
        if !declaration.expression || declaration.expression.kind != .LITERAL {
            log_error("DEMAND_BASE preview was not a Literal.");
            return .STOP;
        }
        (cast(*Literal) declaration.expression).raw_value = "cast(u64) 5";
    } else if source_demand_visitor_action == .NONSCALAR_EDIT {
        identifier := New(Identifier);
        if !identifier {
            log_error("Could not allocate the non-scalar DEMAND_BASE replacement.");
            return .STOP;
        }
        identifier.kind = .IDENTIFIER;
        identifier.name = "DEMAND_AUTHORED_NONSCALAR";
        declaration.expression = cast(*Expression) identifier;
        declaration.decl_flags |= .OMIT_FROM_OUTPUT;
    }
    return .RECURSE;
}

source_demand_owner_controls :: () {
    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;

    cached_owner: Declaration;
    cached_owner.kind = .ENUM;
    cached_owner.name = "Same_Source_Owner";
    current_owner: Declaration;
    current_owner.kind = .ENUM;
    current_owner.name = cached_owner.name;
    assert(*cached_owner != *current_owner);

    cached: C_Parsed_Demand;
    cached.nodes.allocator = context.allocator;
    cached.node_types.allocator = context.allocator;
    cached_node: C_Expression_Node;
    cached_node.kind = .IDENTIFIER;
    cached_node.text = "SAME_SOURCE_OWNER";
    cached_node.source_owner = *cached_owner;
    cached_type: C_Expression_Type_Result;
    cached_type.status = .VALUE;
    cached_type.type.kind = .INTEGER;
    cached_type.type.integer.type_owner = *cached_owner;
    array_add(*cached.nodes, cached_node);
    array_add(*cached.node_types, cached_type);

    workspace: C_Expression_Workspace;
    c_workspace_init(*generation, *workspace);
    defer c_workspace_dispose(*workspace);
    current_node := cached_node;
    current_node.source_owner = *current_owner;
    current_type := cached_type;
    current_type.type.integer.type_owner = *current_owner;
    array_add(*workspace.nodes, current_node);
    array_add(*workspace.node_types, current_type);

    assert(
        !c_parsed_demand_owner_facts_match(*cached, *workspace),
        "same-spelling source declarations must remain distinct owners",
    );
    workspace.nodes[0].source_owner = *cached_owner;
    workspace.node_types[0].type.integer.type_owner = *cached_owner;
    assert(c_parsed_demand_owner_facts_match(*cached, *workspace));
    array_free(cached.nodes);
    array_free(cached.node_types);
}

source_demand_profile_controls :: () {
    first_profile: C_Integer_Profile;
    second_profile: C_Integer_Profile;
    first_context: C_Source_Context;
    first_context.integer_profile = *first_profile;
    second_context := first_context;
    second_context.integer_profile = *second_profile;
    assert(*first_profile != *second_profile);
    assert(!c_source_context_matches(first_context, second_context));

    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;
    cached: C_Parsed_Demand;
    cached.allocator = context.allocator;
    cached.expanded_signature = "same-expanded-input";
    cached.source_signature = "same-semantic-input";
    cached.source_context = first_context;
    cached.nodes.allocator = context.allocator;
    cached.node_types.allocator = context.allocator;
    defer array_free(cached.nodes);
    defer array_free(cached.node_types);
    workspace: C_Expression_Workspace;
    workspace.source_context = second_context;
    tokens: [..] Macro_Token;
    tokens.allocator = context.allocator;
    defer array_free(tokens);
    assert(!c_parsed_demand_matches_current_input(
        *generation, *cached, "same-expanded-input", second_context,
        tokens, *workspace,
    ));
}
