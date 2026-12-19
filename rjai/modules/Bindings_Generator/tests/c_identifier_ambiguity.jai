#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);

    generator: Generator;
    array_add(*generator.options.source_files, "c_identifier_ambiguity.hpp");

    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    init_generator_types(*generation);

    push_context context {
        context.generator = *generator;
        assert(parse_source_files(*generation));

        bindings: Current_Bindings;
        built := current_bindings_build(
            *bindings,
            generator.global_scope.members,
            generation.allocator,
            *generator,
        );
        assert(built.succeeded, built.cause);
        defer current_bindings_dispose(*bindings);

        overloaded := resolve_c_identifier(
            *generation, *bindings, "identifier_overloaded",
        );
        assert(overloaded.classification == .AMBIGUOUS);
        assert(overloaded.lookup.status == .AMBIGUOUS);

        alias := find_by_c_name(*generation, "IDENTIFIER_OVERLOADED_ALIAS");
        assert(alias && alias.kind == .MACRO_DEFINITION);
        value := evaluate_c_macro_integer(*generation, alias, *bindings);
        assert(value.status == .UNSUPPORTED);
        assert(value.reason == "C identifier identifier_overloaded has multiple current owners");
    }

    print("C overloaded identifiers retain ambiguous source owners\n");
}
