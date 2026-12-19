// Public-graph controls need no libclang call, FT library or generated module.
#load "../recipe.jai";

main :: () {
    state: FreeType_Recipe;
    generator: Generator;
    callback_context := context;
    callback_context.freetype_recipe = *state;
    callback_context.generator = *generator;
    push_context callback_context {
        array_add(*state.constants, .{name = "missing"});
        freetype_publish_constants();
        assert(state.failed);
        assert(generator.global_scope.members.count == 0);

        state.failed = false;
        state.constants.count = 0;
        signed_type: CType;
        signed_type.size = 8;
        signed_type.number_flags = ._64BIT | .SIGNED;
        unsigned_type := signed_type;
        unsigned_type.number_flags = ._64BIT;
        minimum: Literal;
        minimum.kind = .LITERAL;
        minimum.literal_kind = .INTEGER;
        minimum.raw_value = sprint("%", S64_MIN);
        maximum := minimum;
        maximum.raw_value = sprint("%", U64_MAX);
        minimum_member: Declaration;
        minimum_member.kind = .DECLARATION;
        minimum_member.expression = *minimum;
        maximum_member := minimum_member;
        maximum_member.expression = *maximum;
        minimum_enum: Enum;
        minimum_enum.kind = .ENUM;
        minimum_enum.type = *signed_type;
        array_add(*minimum_enum.enumerates, *minimum_member);
        maximum_enum: Enum;
        maximum_enum.kind = .ENUM;
        maximum_enum.type = *unsigned_type;
        maximum_enum.flags |= .IS_UNSIGNED;
        array_add(*maximum_enum.enumerates, *maximum_member);
        array_add(*state.constants,
            .{name = "signed_minimum", carrier = *minimum_enum, source_type = *signed_type},
            .{name = "unsigned_maximum", carrier = *maximum_enum, source_type = *unsigned_type});
        freetype_publish_constants();
        assert(!state.failed);
        assert(generator.global_scope.members.count == 2);
        signed_cast := cast(*Type_Cast) generator.global_scope.members[0].expression;
        unsigned_cast := cast(*Type_Cast) generator.global_scope.members[1].expression;
        assert(signed_cast.type_name == "long long");
        assert(unsigned_cast.type_name == "unsigned long long");
        assert((cast(*Literal) signed_cast.operand).raw_value == "-9223372036854775808");
        assert((cast(*Literal) unsigned_cast.operand).raw_value == "18446744073709551615");

        contradictory := signed_type;
        contradictory.number_flags = ._32BIT | .SIGNED;
        assert(!freetype_integer_type(*contradictory));
        assert(freetype_integer_type(*signed_type));
        assert(freetype_integer_type(*unsigned_type));
    }
}
