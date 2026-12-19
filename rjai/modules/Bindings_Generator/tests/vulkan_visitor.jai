#import "Basic";
#load "module.jai";

command_count, enum_count, typedef_count, record_count: s64;

main :: () {
    generator: Generator;
    signed_type, unsigned_type: CType;
    generator.type_def_s32 = *signed_type;
    generator.type_def_u32 = *unsigned_type;
    context.generator = *generator;
    result: Enum;
    result.kind = .ENUM;
    result.name = "VkResult";
    result.flags |= .IS_UNSIGNED;
    assert(vulkan_visitor(*result, null) == .RECURSE);
    assert(result.type == *signed_type && !(result.flags & .IS_UNSIGNED));
    flags: Enum;
    flags.kind = .ENUM;
    flags.name = "VkExampleFlagBits";
    assert(vulkan_visitor(*flags, null) == .RECURSE);
    assert(flags.type == *unsigned_type);
    assert(flags.flags & .IS_UNSIGNED);
    assert(flags.flags & .IS_ENUM_FLAGS);
    assert(flags.flags & .VALUES_IN_HEX);
    ordinary: Enum;
    ordinary.kind = .ENUM;
    ordinary.name = "VkStructureType";
    assert(vulkan_visitor(*ordinary, null) == .RECURSE);
    assert(ordinary.type == *unsigned_type && ordinary.flags & .IS_UNSIGNED);
    assert(!(ordinary.flags & .IS_ENUM_FLAGS));
    assert(enum_count == 3 && command_count == 0);
    print("Vulkan visitor selects enum backing and flag policy\n");
}
