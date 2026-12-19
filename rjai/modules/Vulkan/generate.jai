// Generated C declarations come from the pinned Vulkan-Headers 1.1.85 source.
// From rjai/: python3 modules/Vulkan/generate.py

#import "Basic";
#import "String";
#import "File";
#import "Bindings_Generator";

Vulkan_S_Type_Default :: struct {
    struct_name, enum_name: string;
}

#load "source/s_type_defaults.jai";

generation_valid := true;
record_count: s64;
enum_count: s64;
typedef_count: s64;
command_count: s64;
default_count: s64;

main :: () {
    options: Generate_Bindings_Options;
    options.os = .LINUX;
    options.cpu = .X64;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_printf_wrappers = false;
    // libclang versions differ on which comments belong to macros.
    options.try_to_preserve_comments = false;
    options.log_unsupported = true;
    options.strip_flags = Strip_Flags.INLINED_FUNCTIONS | .FUNCTIONS_WITH_VALIST;
    options.visitor = vulkan_visitor;
    options.will_print_bindings = prepare_vulkan_output;

    array_add(*options.include_paths, "source");
    array_add(*options.path_fragments_to_treat_as_non_system_paths, "source/");
    array_add(*options.source_files, "source/vulkan.h");

    options.header = #string HEADER
// Generated from Vulkan-Headers sdk-1.1.85.0, commit 2fd5a24ec4a6df303b2155b3f85b6b8c1d56f6c0.
// C ABI declarations are produced by the repository's Bindings_Generator.
HEADER;

    builder, success := generate_bindings(options, log_results = true);
    if !success || !generation_valid exit(1);
    if record_count != 349 || enum_count != 129 || typedef_count != 549 || command_count != 309 || default_count != 249 {
        log_error(
            "Vulkan 1.1.85 declaration closure changed: % records, % enums, % typedefs, % commands, % sType defaults.",
            record_count, enum_count, typedef_count, command_count, default_count
        );
        exit(1);
    }

    if !write_entire_file("generated.jai", *builder) {
        log_error("Could not write generated bindings to generated.jai.");
        exit(1);
    }
    log("Generated Vulkan 1.1.85 bindings: % commands, % records, % enums.", command_count, record_count, enum_count);
}

vulkan_visitor :: (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .MACRO_DEFINITION && is_root_macro(decl.name) {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }

    if decl.kind == .MACRO_DEFINITION && decl.name == "VK_QUEUE_FAMILY_EXTERNAL" {
        make_typed_unsigned_macro(decl, "0xfffffffe");
    } else if decl.kind == .MACRO_DEFINITION && decl.name == "VK_QUEUE_FAMILY_FOREIGN_EXT" {
        make_typed_unsigned_macro(decl, "0xfffffffd");
    }

    if decl.kind == .ENUM {
        enumeration := cast(*Enum) decl;
        if enumeration.name == "VkResult" {
            enumeration.type = context.generator.type_def_s32;
            enumeration.flags &= ~.IS_UNSIGNED;
        } else {
            enumeration.type = context.generator.type_def_u32;
            enumeration.flags |= .IS_UNSIGNED;
        }

        if contains(enumeration.name, "FlagBits") {
            enumeration.flags |= .IS_ENUM_FLAGS;
            enumeration.flags |= .VALUES_IN_HEX;
        }
    }

    if decl.kind == .FUNCTION {
        command_count += 1;
    } else if decl.kind == .ENUM {
        enum_count += 1;
    } else if decl.kind == .TYPEDEF {
        typedef_count += 1;
    } else if decl.kind == .STRUCT {
        record := cast(*Struct) decl;
        if !(decl.decl_flags & Declaration_Flags.IS_FORWARD_DECLARATION) {
            record_count += 1;
        }
    }

    return .RECURSE;
}

make_typed_unsigned_macro :: (macro: *Declaration, value: string) {
    literal := New(Literal);
    literal.kind = .LITERAL;
    literal.literal_kind = .INTEGER;
    literal.raw_value = value;

    conversion := New(Type_Cast);
    conversion.kind = .TYPE_CAST;
    conversion.type_name = "uint32_t";
    conversion.operand = cast(*Expression) literal;
    macro.expression = cast(*Expression) conversion;
}

prepare_vulkan_output :: () {
    generator := context.generator;
    library: Generator_Library;
    library.filename = "libvulkan.so.1";
    library.identifier = "libvulkan";
    library.is_system = true;
    array_add(*generator.libraries, library);

    structure_type := find_declaration("VkStructureType", .ENUM);
    if !structure_type {
        log_error("Pinned Vulkan headers did not declare VkStructureType.");
        generation_valid = false;
        return;
    }
    structure := cast(*Enum) structure_type;

    for mapping: VULKAN_S_TYPE_DEFAULTS {
        record := find_declaration(mapping.struct_name, .STRUCT);
        if !record {
            log_error("Pinned vk.xml maps sType for missing record %.", mapping.struct_name);
            generation_valid = false;
            continue;
        }
        member: *Declaration;
        for (cast(*Struct) record).declarations {
            if it.kind == .DECLARATION && it.name == "sType" {
                member = it;
                break;
            }
        }
        if !member {
            log_error("Pinned vk.xml maps sType for %, but the C record has no sType member.", mapping.struct_name);
            generation_valid = false;
            continue;
        }

        value: *Declaration;
        for structure.enumerates {
            if it.name == mapping.enum_name {
                value = it;
                break;
            }
        }
        if !value {
            log_error("Pinned vk.xml sType value % is absent from VkStructureType.", mapping.enum_name);
            generation_valid = false;
            continue;
        }

        literal := New(Literal);
        literal.kind = .LITERAL;
        literal.literal_kind = .ENUM;
        literal.enum_type = structure;
        literal.enum_value = value;
        member.expression = literal;
        default_count += 1;
    }

    if VULKAN_S_TYPE_DEFAULTS.count != 249 {
        log_error("Expected 249 concrete Vulkan sType defaults, found %.", VULKAN_S_TYPE_DEFAULTS.count);
        generation_valid = false;
    }

    replace_flag_aliases();

    for generator.global_scope.members {
        if it.kind != .FUNCTION continue;
        if it.decl_flags & .OMIT_FROM_OUTPUT {
            log_error("Vulkan command % was omitted by Bindings_Generator.", it.name);
            generation_valid = false;
            continue;
        }
        it.library_index = 0;
    }
}

replace_flag_aliases :: () {
    generator := context.generator;
    for generator.global_scope.members {
        if it.kind != .TYPEDEF || !it.type || !it.type.type_of_typedef continue;
        if it.type.type_of_typedef.name != "VkFlags" continue;

        enum_name := replace(it.name, "Flags", "FlagBits");
        enum_decl := find_declaration(enum_name, .ENUM);
        if !enum_decl continue;

        alias_type := New(CType);
        alias_type.type_of_enum = cast(*Enum) enum_decl;
        alias_type.size = enum_decl.type.size;
        alias_type.alignment = enum_decl.type.alignment;
        it.type = alias_type;
    }
}

find_declaration :: (name: string, kind: C_Kind) -> *Declaration {
    for context.generator.global_scope.members {
        if it.kind == kind && it.name == name return it;
    }
    return null;
}

is_root_macro :: (name: string) -> bool {
    for string.[
        "VK_NULL_HANDLE",
        "VK_TRUE",
        "VK_FALSE",
        "VK_WHOLE_SIZE",
        "VK_API_VERSION_1_0",
        "VK_API_VERSION_1_1",
        "VK_ATTACHMENT_UNUSED",
        "VK_QUEUE_FAMILY_IGNORED",
        "VK_REMAINING_ARRAY_LAYERS",
        "VK_REMAINING_MIP_LEVELS",
        "VK_SUBPASS_EXTERNAL",
        "VK_MAX_PHYSICAL_DEVICE_NAME_SIZE",
        "VK_UUID_SIZE",
        "VK_MAX_MEMORY_TYPES",
        "VK_MAX_MEMORY_HEAPS",
        "VK_MAX_EXTENSION_NAME_SIZE",
        "VK_MAX_DESCRIPTION_SIZE",
    ] if name == it return true;
    return false;
}
