#import "Basic";
#load "module.jai";

main :: () {
    generator: Generator;
    generator.options.visitor = null;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    declaration: Declaration;
    declaration.kind = .DECLARATION;
    declaration.name = "argument";
    declaration.output_name = declaration.name;
    members := (*Declaration).[*declaration];
    initial: Current_Bindings;
    built := current_bindings_build(*initial, members, context.allocator, *generator);
    assert(built.succeeded && initial.rows.count == 1);
    rows := initial.rows.data;
    defer current_bindings_dispose(*initial);
    final: Current_Bindings;
    defer current_bindings_dispose(*final);
    assert(settle_graph_type_dependencies(
        *generation, members, *final,
        selected_mode = .INNER_WRAPPER_CALL, initial_bindings = *initial,
    ));
    assert(initial.rows.count == 0 && initial.by_name.keys.count == 0);
    assert(initial.by_declaration.keys.count == 0);
    assert(final.rows.count == 1 && final.rows.data == rows);
    selected := current_bindings_lookup_name(*final, "argument");
    assert(selected.status == .FOUND && selected.declaration == *declaration);
    again := current_bindings_build(*initial, members, context.allocator, *generator);
    assert(again.succeeded);
    assert(settle_graph_type_dependencies(
        *generation, members, selected_mode = .INNER_WRAPPER_CALL, initial_bindings = *initial,
    ));
    assert(initial.rows.count == 0 && initial.by_name.keys.count == 0);
    assert(generation.success);
    signature_enum_membership(*generation);
    signature_membership(*generation);
    print("initial binding batches transfer with one owner\n");
}

signature_membership :: (generation: *Generator_State) {
    generator := generation.generator;
    scope: Namespace;
    scope.kind = .NAMESPACE;
    scope.name = "Api";
    defer array_free(scope.declarations);
    alias: Typedef;
    alias.kind = .TYPEDEF;
    alias.name = "Count";
    alias.output_name = alias.name;
    pointee, pointer: CType;
    pointee.type_of_typedef = *alias;
    pointer.pointer_to = *pointee;
    push_context,defer_pop context;
    context.generator = generator;
    alias.parent = cast(*Declaration) *scope;
    array_add(*scope.declarations, cast(*Declaration) *alias);
    array_add(*generator.global_scope.members, cast(*Declaration) *scope);
    defer array_free(generator.global_scope.members);
    argument: Declaration;
    argument.kind = .DECLARATION;
    argument.name = "Count";
    roots := (*Declaration).[*argument, cast(*Declaration) *alias];
    globals: Current_Bindings;
    defer current_bindings_dispose(*globals);
    view: Current_Bindings;
    defer current_bindings_dispose(*view);
    built := function_bindings_build(generation, *view, roots, *globals);
    assert(built.succeeded);
    assert(current_bindings_lookup_name(*view, "Count").status == .AMBIGUOUS);
    assert(current_global_view(*view, generator) == *globals);
    assert(type_name_in_view(*pointer, *view) == "*Count");
    assert(current_bindings_lookup_qualified_name(*view, "Api::Count").declaration == cast(*Declaration) *alias);
    assert(current_bindings_lookup_qualified_name(*view, "::Count").declaration == *argument);
    current_bindings_dispose(*view);
    built = function_bindings_build(generation, *view, .[], *globals);
    assert(built.succeeded);
    assert(current_bindings_lookup_name(*view, "Count").declaration == cast(*Declaration) *alias);
    assert(current_bindings_lookup_owner(*view, *argument).status == .ABSENT);
    current_bindings_dispose(*view);
    current_bindings_dispose(*globals);

    // Selecting the type as a direct root bypasses inherited omission for
    // this signature, not for other functions in the same pass.
    scope.decl_flags |= .OMIT_FROM_OUTPUT;
    built = function_bindings_build(generation, *view, roots, *globals);
    assert(built.succeeded);
    assert(current_bindings_lookup_owner(*view, cast(*Declaration) *alias).status == .FOUND);
    assert(current_bindings_lookup_owner(*globals, cast(*Declaration) *alias).status == .BLOCKED);
    // The global spelling of a default cannot use that signature-only owner.
    assert(!current_global_view(*view, generator));
    assert(type_name_in_view(*pointer, *view) == "*void");
}

signature_enum_membership :: (generation: *Generator_State) {
    generator := generation.generator;
    defer array_reset(*generator.global_scope.members);
    owner: Enum;
    owner.kind = .ENUM;
    owner.name = "Mode";
    member: Declaration;
    member.kind = .DECLARATION;
    member.name = "FAST";
    member.parent = cast(*Declaration) *owner;
    array_add(*owner.enumerates, *member);
    defer array_free(owner.enumerates);
    array_add(*generator.global_scope.members, cast(*Declaration) *owner);

    argument: Declaration;
    argument.kind = .DECLARATION;
    argument.name = member.name;
    roots := (*Declaration).[*argument, cast(*Declaration) *owner];
    globals, view: Current_Bindings;
    defer current_bindings_dispose(*globals);
    defer current_bindings_dispose(*view);
    built := function_bindings_build(generation, *view, roots, *globals);
    assert(built.succeeded && view.globals == *globals && view.rows.count == 1);
    assert(current_bindings_lookup_name(*view, "FAST").status == .AMBIGUOUS);
    assert(current_bindings_lookup_qualified_name(*view, "Mode::FAST").declaration == *member);
    current_bindings_dispose(*view);
    current_bindings_dispose(*globals);

    // The omitted macro projects to the same member, but inherits its
    // scope's omission. Selecting the enum first changes which row wins.
    hidden: Namespace;
    hidden.kind = .NAMESPACE;
    hidden.decl_flags |= .OMIT_FROM_OUTPUT;
    projection: Literal;
    projection.literal_kind = .ENUM;
    projection.enum_type = *owner;
    projection.enum_value = *member;
    alias: Declaration;
    alias.kind = .MACRO_DEFINITION;
    alias.name = member.name;
    alias.decl_flags |= .OMIT_FROM_OUTPUT;
    alias.expression = cast(*Expression) *projection;
    alias.parent = cast(*Declaration) *hidden;
    array_add(*hidden.declarations, *alias);
    defer array_free(hidden.declarations);
    array_add(*generator.global_scope.members, cast(*Declaration) *hidden);
    built = function_bindings_build(generation, *view, roots, *globals);
    assert(built.succeeded);
    assert(current_bindings_lookup_owner(*globals, *member).status == .FOUND);
    assert(current_bindings_lookup_owner(*view, *member).status == .BLOCKED);
}
