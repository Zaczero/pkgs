#import "Basic";
#load "module.jai";

main :: () {
    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;
    defer release_graph_string_index(generation.graph_text_custody, generation.allocator);
    plan: Generation_Draft;
    init_generation_draft(*generation, *plan);
    defer dispose_generation_draft(*generation, *plan);
    unsigned_backing: CType;
    unsigned_backing.size = 4;
    unsigned_backing.number_flags = ._32BIT;
    signed_backing: CType;
    signed_backing.size = 2;
    signed_backing.number_flags = Number_Flags._16BIT | .SIGNED;

    unsigned_enum: Enum;
    unsigned_enum.flags = .IS_ENUM_FLAGS;
    unsigned_enum.enumerates.allocator = context.allocator;
    defer array_free(unsigned_enum.enumerates);
    unsigned_first, unsigned_second: Declaration;
    array_add(*unsigned_enum.enumerates, *unsigned_first, *unsigned_second);
    signed_enum: Enum;
    signed_enum.flags = Enum.Enum_Flags.IS_UNSIGNED | .VALUES_IN_HEX;
    signed_enum.enumerates.allocator = context.allocator;
    defer array_free(signed_enum.enumerates);
    signed_member: Declaration;
    array_add(*signed_enum.enumerates, *signed_member);
    omitted_enum: Enum;
    omitted_enum.type = *unsigned_backing;
    fallback: Declaration;
    fallback.decl_flags = .OMIT_FROM_OUTPUT;
    fallback_info: Declaration_Info;
    fallback_info.macro_publication = .PUBLISHED_TYPE;
    fallback_info.enum_projection_member = *signed_member;
    array_add(*plan.fallback_macros, .{
        declaration = *fallback,
        info = *fallback_info,
    });
    array_add(*plan.enum_backings,
        .{enum_type = *unsigned_enum, backing = *unsigned_backing, is_unsigned = true},
        .{enum_type = *signed_enum, backing = *signed_backing, is_unsigned = false},
        .{enum_type = *omitted_enum, backing = *signed_backing, omit_enum = true, fallback_count = 1},
    );
    publish_generation_draft(*generation, *plan);
    assert(plan.committed);
    assert(unsigned_enum.type == *unsigned_backing);
    assert(unsigned_first.type == *unsigned_backing && unsigned_second.type == *unsigned_backing);
    assert((unsigned_enum.flags & .IS_UNSIGNED) != 0 && (unsigned_enum.flags & .IS_ENUM_FLAGS) != 0);
    assert(signed_enum.type == *signed_backing && signed_member.type == *signed_backing);
    assert((signed_enum.flags & .IS_UNSIGNED) == 0 && (signed_enum.flags & .VALUES_IN_HEX) != 0);
    assert((omitted_enum.decl_flags & .OMIT_FROM_OUTPUT) != 0);
    assert(omitted_enum.type == *unsigned_backing);
    assert((fallback.decl_flags & .OMIT_FROM_OUTPUT) == 0);
    assert(fallback_info.macro_publication == .PUBLISHED_VALUE);
    assert(fallback_info.enum_projection_member == null);
    print("enum backing publication preserves members and fallback policy\n");
}
