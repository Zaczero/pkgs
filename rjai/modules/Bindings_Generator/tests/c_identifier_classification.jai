#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);

    generator: Generator;
    array_add(*generator.options.source_files, "c_identifier_classification.h");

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

        enum_member := resolve_c_identifier(
            *generation, *bindings, "IDENTIFIER_READY",
        );
        assert(enum_member.classification == .ENUM_CONSTANT);
        assert(enum_member.constant_value.status == .VALUE);
        assert(enum_member.constant_value.value.bits == 23);

        object := find_by_c_name(*generation, "identifier_object");
        const_object := find_by_c_name(*generation, "identifier_const_object");
        function := find_by_c_name(*generation, "identifier_function");
        assert(object && const_object && function);
        object_value := resolve_c_identifier(*generation, *bindings, "identifier_object");
        const_value := resolve_c_identifier(*generation, *bindings, "identifier_const_object");
        function_value := resolve_c_identifier(*generation, *bindings, "identifier_function");
        assert(object_value.classification == .ADDRESSABLE_OBJECT);
        assert(object_value.expression_type.declaration == object);
        assert(const_value.classification == .ADDRESSABLE_OBJECT);
        assert(const_value.expression_type.declaration == const_object);
        assert(function_value.classification == .ADDRESSABLE_FUNCTION);
        assert(function_value.expression_type.declaration == function);

        type_value := resolve_c_identifier(*generation, *bindings, "Identifier_Type");
        assert(type_value.classification == .TYPE_NAME);
        assert(type_value.lookup.status == .FOUND);

        missing := resolve_c_identifier(*generation, *bindings, "IDENTIFIER_DOES_NOT_EXIST");
        assert(missing.classification == .MISSING);
        assert(missing.lookup.status == .ABSENT);

        self_cycle := resolve_c_identifier(*generation, *bindings, "IDENTIFIER_SELF_CYCLE");
        cycle_a := resolve_c_identifier(*generation, *bindings, "IDENTIFIER_CYCLE_A");
        cycle_b := resolve_c_identifier(*generation, *bindings, "IDENTIFIER_CYCLE_B");
        assert(self_cycle.classification == .NONADDRESSABLE);
        assert(cycle_a.classification == .NONADDRESSABLE);
        assert(cycle_b.classification == .NONADDRESSABLE);

        enum_alias := macro_integer(*generation, *bindings, "IDENTIFIER_ENUM_ALIAS");
        assert(enum_alias.status == .VALUE && enum_alias.value.bits == 23);
        cast_value := macro_integer(*generation, *bindings, "IDENTIFIER_CAST_VALUE");
        assert(cast_value.status == .VALUE && cast_value.value.bits == 19);

        object_alias := macro_integer(*generation, *bindings, "IDENTIFIER_OBJECT_ALIAS");
        assert(object_alias.status == .UNSUPPORTED);
        assert(object_alias.reason == "C object identifier_object is not a compile-time scalar constant");
        function_alias := macro_integer(*generation, *bindings, "IDENTIFIER_FUNCTION_ALIAS");
        assert(function_alias.status == .UNSUPPORTED);
        assert(function_alias.reason == "C function identifier_function is not a compile-time scalar constant");
        type_alias_value := macro_integer(*generation, *bindings, "IDENTIFIER_TYPE_VALUE");
        assert(type_alias_value.status == .UNSUPPORTED);
        assert(type_alias_value.reason == "C type name Identifier_Type is used as a value");
        type_alias_cast_value := macro_integer(
            *generation, *bindings, "IDENTIFIER_TYPE_CAST_VALUE",
        );
        assert(type_alias_cast_value.status == .UNSUPPORTED);
        assert(type_alias_cast_value.reason == "C type name Identifier_Type is used as a value");
        unknown_alias := macro_integer(*generation, *bindings, "IDENTIFIER_UNKNOWN_ALIAS");
        assert(unknown_alias.status == .UNSUPPORTED);
        assert(unknown_alias.reason == "C identifier IDENTIFIER_DOES_NOT_EXIST has no current canonical C declaration");
        cycle_alias := macro_integer(*generation, *bindings, "IDENTIFIER_CYCLE_A");
        assert(cycle_alias.status == .UNSUPPORTED);
        assert(cycle_alias.reason == "C identifier IDENTIFIER_CYCLE_A is not an addressable object or function");

        object_address := macro_integer(
            *generation, *bindings, "IDENTIFIER_OBJECT_ADDRESS",
        );
        assert(object_address.status == .VALUE && object_address.is_address);
        assert(object_address.address_declaration == object);
        assert(!object_address.address_is_function);
        function_address := macro_integer(
            *generation, *bindings, "IDENTIFIER_FUNCTION_ADDRESS",
        );
        assert(function_address.status == .VALUE && function_address.is_address);
        assert(function_address.address_declaration == function);
        assert(function_address.address_is_function);

        current_bindings_dispose(*bindings);
        object.decl_flags |= .OMIT_FROM_OUTPUT;
        built = current_bindings_build(
            *bindings,
            generator.global_scope.members,
            generation.allocator,
            *generator,
        );
        assert(built.succeeded, built.cause);
        omitted_object := resolve_c_identifier(*generation, *bindings, "identifier_object");
        assert(omitted_object.classification == .OMITTED);
        assert(omitted_object.lookup.status == .BLOCKED);
    }

    print("C identifier classification preserves source ownership\n");
}

macro_integer :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
) -> C_Integer_Result {
    macro := find_by_c_name(generation, name);
    assert(macro && macro.kind == .MACRO_DEFINITION);
    return evaluate_c_macro_integer(generation, macro, bindings);
}
