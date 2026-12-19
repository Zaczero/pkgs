// A visitor can attach one expression to defaults in two lexical scopes.
#import "Basic";
#load "../module.jai";

main :: () {
    generator: Generator;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    generation.info.allocator = context.allocator;
    generation.owned_strings.allocator = context.allocator;
    defer release_generation_operation(*generation);
    defer array_free(generator.global_scope.members);
    push_context,defer_pop context;
    context.generator = *generator;

    literal: Literal;
    literal.raw_value = "1";
    conversion: Type_Cast;
    conversion.kind = .TYPE_CAST;
    conversion.type_name = "Count";
    conversion.operand = cast(*Expression) *literal;
    scope: [2] Namespace;
    alias: [2] Typedef;
    data: CType;
    data.size = 4;
    data.alignment = 4;
    data.number_flags = ._32BIT | .SIGNED;
    generator.type_def_s32 = *data;
    defaults: [2] Declaration;
    defer for scope array_free(it.declarations);
    for i: 0..1 {
        scope[i].kind = .NAMESPACE;
        scope[i].name = ifx i then "Other" else "Api";
        alias[i].kind = .TYPEDEF;
        alias[i].parent = cast(*Declaration) *scope[i];
        alias[i].name = "Count";
        alias[i].output_name = ifx i then "OtherCount" else "ApiCount";
        alias[i].type = *data;
        array_add(*scope[i].declarations, cast(*Declaration) *alias[i]);
        defaults[i].kind = .DECLARATION;
        defaults[i].name = ifx i then "second" else "first";
        defaults[i].expression = cast(*Expression) *conversion;
        info := register_declaration(*generation, *defaults[i]);
        assert(info != null);
        info.source_context.lookup_scope = "Api";
        array_add(*generator.global_scope.members, cast(*Declaration) *scope[i], *defaults[i]);
    }
    bindings: Current_Bindings;
    defer current_bindings_dispose(*bindings);
    built := current_global_bindings_build(*generation, *bindings);
    assert(built.succeeded);

    // Shared in one scope: one cast fixup, no cycle and no publication.
    draft: Generation_Draft;
    init_generation_draft(*generation, *draft);
    assert(materialize_c_macro_values(*generation, *bindings, *draft));
    assert(draft.casts.count == 1 && draft.casts[0].type_name == "ApiCount");
    dispose_generation_draft(*generation, *draft);

    // The second lexical scope must be visited, even for this same pointer.
    other := info_of(*generation, *defaults[1]);
    other.source_context.lookup_scope = "Other";
    conflict: Generation_Draft;
    init_generation_draft(*generation, *conflict);
    defer dispose_generation_draft(*generation, *conflict);
    assert(!materialize_c_macro_values(*generation, *bindings, *conflict));
    assert(!generation.success && conversion.type_name == "Count");

    // Re-entering an active expression, unlike sharing a finished one, fails.
    generation.success = true;
    other.source_context.lookup_scope = "Api";
    conversion.operand = cast(*Expression) *conversion;
    cyclic: Generation_Draft;
    init_generation_draft(*generation, *cyclic);
    defer dispose_generation_draft(*generation, *cyclic);
    assert(!materialize_c_macro_values(*generation, *bindings, *cyclic));
    assert(!generation.success && conversion.type_name == "Count");
}
