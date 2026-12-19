#import "Basic";
#import "File";
#import "String";
Bindings_Generator :: #import "Bindings_Generator";
using Bindings_Generator;

// The visitor changes names and constants, never record or procedure types.
FreeType_Constant :: struct {
    name: string;
    carrier: *Enum;
    source_type: *CType;
}

FreeType_Recipe :: struct {
    constants: [..] FreeType_Constant;
    constants_file: string;
    carriers_file: string;
    failed: bool;
}

#add_context freetype_recipe: *FreeType_Recipe;

generate_freetype :: (
    include_directory: string,
    archive_directory: string,
    recipe_directory: string,
    output_filename: string,
    target_os: Operating_System_Tag = .LINUX,
    target_cpu: CPU_Tag = .X64,
    target_triple: string = "",
    target_sysroot: string = "",
    resource_dir: string = "",
) -> bool {
    state: FreeType_Recipe;
    if !is_absolute_path(include_directory)
        || !is_absolute_path(archive_directory)
        || !is_absolute_path(recipe_directory)
        || (target_sysroot && !is_absolute_path(target_sysroot))
        || (resource_dir && !is_absolute_path(resource_dir)) {
        log_error("freetype: use absolute include, archive, recipe, sysroot and resource directories");
        return false;
    }
    if resource_dir && !target_sysroot {
        log_error("freetype: an explicit Clang resource directory requires an SDK sysroot");
        return false;
    }
    #if OS == .WINDOWS {
        state.constants_file = path_join(recipe_directory, "constants.def", separator = #char "\\");
        state.carriers_file = path_join(recipe_directory, "carriers.h", separator = #char "\\");
    } else {
        state.constants_file = path_join(recipe_directory, "constants.def");
        state.carriers_file = path_join(recipe_directory, "carriers.h");
    }
    defer free(state.constants_file);
    defer free(state.carriers_file);
    constants_allocator := context.default_allocator;
    constants, read_ok := read_freetype_constants(state.constants_file, constants_allocator);
    defer free(constants, allocator = constants_allocator);
    if !read_ok return false;
    defer array_free(state.constants);
    lines := line_split(constants, skip_empty = true);
    defer array_free(lines);
    for line: lines {
        prefix :: "JAI_FT_CONSTANT(";
        if !begins_with(line, prefix) || !ends_with(line, ")") {
            log_error("freetype: invalid constant-input row in %: %", state.constants_file, line);
            return false;
        }
        name := slice(line, prefix.count, line.count - prefix.count - 1);
        for state.constants if it.name == name {
            log_error("freetype: duplicate requested constant %", name);
            return false;
        }
        array_add(*state.constants, .{name = name});
    }
    if !state.constants.count {
        log_error("freetype: empty constant input %", state.constants_file);
        return false;
    }

    options: Generate_Bindings_Options;
    defer array_free(options.source_files);
    defer array_free(options.include_paths);
    defer array_free(options.extra_clang_arguments);
    defer array_free(options.libraries);
    defer array_free(options.library_search_paths);
    options.os = target_os;
    options.cpu = target_cpu;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    // FT callbacks retain their C calling convention; no printf wrapper family.
    options.generate_printf_wrappers = false;
    options.strip_flags = .INLINED_FUNCTIONS | .FUNCTIONS_WITH_VALIST;
    options.header = "// FreeType 2.14.3 bindings. Regenerate with generate.jai; do not edit.\n";
    array_add(*options.source_files, state.carriers_file);
    array_add(*options.include_paths, include_directory, recipe_directory);
    array_add(*options.extra_clang_arguments, "-x", "c", "-std=gnu17");
    if resource_dir array_add(*options.extra_clang_arguments, tprint("-resource-dir=%", resource_dir));
    if target_triple array_add(*options.extra_clang_arguments, "-target", target_triple);
    if target_sysroot {
        options.use_host_system_include_fallback = false;
        array_add(*options.extra_clang_arguments, "--sysroot", target_sysroot);
        if target_os == .LINUX && !target_triple
            array_add(*options.extra_clang_arguments, tprint("--gcc-toolchain=%/usr", target_sysroot));
    }
    archive := ifx target_os == .WINDOWS then "freetype.lib" else "libfreetype.a";
    array_add(*options.libraries, .{identifier = "freetype", filename = archive});
    array_add(*options.library_search_paths, archive_directory);
    options.visitor = freetype_visit;
    options.will_print_bindings = freetype_publish_constants;

    return generate_freetype_output(options, *state, output_filename);
}

read_freetype_constants :: (path: string, allocator: Allocator) -> string, bool {
    // Reclaim File's temporary C path without shortening the returned bytes.
    auto_release_temp();
    return read_entire_file(path, allocator = allocator);
}

generate_freetype_output :: (
    options: Generate_Bindings_Options,
    state: *FreeType_Recipe,
    output_filename: string,
) -> bool {
    auto_release_temp();
    push_allocator(temp);
    // Form the callback context after changing allocators, so callbacks
    // create every public graph node in this same lifetime scope.
    callback_context := context;
    callback_context.freetype_recipe = state;
    push_context callback_context {
        builder, success := generate_bindings(options, log_results = true);
        defer free_buffers(*builder);
        if !success || state.failed return false;
        // Consume the output before the graph and builder arena is released.
        publication := Bindings_Generator.write_generated_output(output_filename, *builder);
        if publication == .OUTCOME_UNCERTAIN {
            log_error("freetype: output replacement outcome is uncertain for %; inspect the destination before retrying", output_filename);
        }
        return publication == .PUBLISHED;
    }
}

freetype_failure :: (message: string) {
    context.freetype_recipe.failed = true;
    log_error("freetype: %", message);
}

freetype_find_constant :: (name: string) -> *FreeType_Constant {
    for * context.freetype_recipe.constants if it.name == name return it;
    return null;
}

// CXFile is operation-borrowed. Copy its name during the callback and dispose
// the native string before returning; no location handles are stored by us.
freetype_is_input :: (decl: *Declaration) -> bool {
    if !decl.location.file return false;
    native := clang_getFileName(decl.location.file);
    defer clang_disposeString(native);
    bytes := clang_getCString(native);
    if !bytes return false;
    filename := copy_string(to_string(bytes));
    defer free(filename);
    #if OS == .WINDOWS path_overwrite_separators(filename, #char "\\");
    state := context.freetype_recipe;
    return filename == state.constants_file || filename == state.carriers_file;
}

freetype_scalar :: (type: *CType) -> *CType {
    current := type;
    while current && current.type_of_typedef current = current.type_of_typedef.type;
    return current;
}

freetype_visit :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    enum_prefix :: "Jai_FT_Constant_";
    type_prefix :: "Jai_FT_Type_";
    if begins_with(decl.name, enum_prefix) || begins_with(decl.name, type_prefix) {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        if parent || !freetype_is_input(decl) {
            freetype_failure(sprint("private carrier % has the wrong source or parent", decl.name));
            return .STOP;
        }
        if begins_with(decl.name, type_prefix) {
            name := slice(decl.name, type_prefix.count, decl.name.count - type_prefix.count);
            requested := freetype_find_constant(name);
            if !requested || decl.kind != .TYPEDEF {
                freetype_failure(sprint("unexpected type carrier %", decl.name));
                return .STOP;
            }
            scalar := freetype_scalar(decl.type);
            if requested.source_type || !freetype_integer_type(scalar) {
                freetype_failure(sprint("duplicate or noninteger type carrier %", name));
                return .STOP;
            }
            requested.source_type = scalar;
        } else {
            name := slice(decl.name, enum_prefix.count, decl.name.count - enum_prefix.count);
            requested := freetype_find_constant(name);
            if !requested || decl.kind != .ENUM {
                freetype_failure(sprint("unexpected value carrier %", decl.name));
                return .STOP;
            }
            e := cast(*Enum) decl;
            if requested.carrier || e.enumerates.count != 1 || !freetype_integer_type(e.type) {
                freetype_failure(sprint("duplicate or malformed value carrier %", name));
                return .STOP;
            }
            value := e.enumerates[0];
            if value.kind != .DECLARATION || value.name != sprint("Jai_FT_Value_%", name)
                || !value.expression || value.expression.kind != .LITERAL {
                freetype_failure(sprint("invalid enumerator carrier %", name));
                return .STOP;
            }
            literal := cast(*Literal) value.expression;
            if literal.literal_kind != .INTEGER {
                freetype_failure(sprint("noninteger enumerator carrier %", name));
                return .STOP;
            }
            requested.carrier = e;
        }
        return .STOP;
    }
    if !parent && decl.kind == .MACRO_DEFINITION && freetype_find_constant(decl.name) {
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
        return .STOP;
    }
    if decl.kind == .ENUM {
        e := cast(*Enum) decl;
        if e.enumerates.count && !e.name {
            prefix := "";
            if begins_with(e.enumerates[0].name, "FT_Err_") {
                e.output_name = "FT_Err";
                prefix = "FT_Err_";
            } else if begins_with(e.enumerates[0].name, "FT_Mod_Err_") {
                e.output_name = "FT_Mod_Err";
                prefix = "FT_Mod_Err_";
            }
            if prefix {
                e.flags &= ~.IS_ANONYMOUS;
                e.decl_flags &= ~.IS_ANONYMOUS;
                for e.enumerates {
                    if !begins_with(it.name, prefix) {
                        freetype_failure(sprint("mixed error enum member %", it.name));
                    } else {
                        it.output_name = slice(it.name, prefix.count, it.name.count - prefix.count);
                    }
                }
            }
        }
    }
    return .RECURSE;
}

freetype_integer_type :: (type: *CType) -> bool {
    if !type || type.pointer_to || type.array_element_type || type.type_of_function
        || type.type_of_struct || type.type_of_enum || type.unsupported_spelling return false;
    widths := type.number_flags & (._8BIT | ._16BIT | ._32BIT | ._64BIT);
    return !(type.number_flags & .FLOAT)
        && ((widths == ._8BIT && type.size == 1)
            || (widths == ._16BIT && type.size == 2)
            || (widths == ._32BIT && type.size == 4)
            || (widths == ._64BIT && type.size == 8));
}

freetype_cast_name :: (type: *CType) -> string {
    signed := (type.number_flags & .SIGNED) != 0;
    if type.size == {
        case 1; return ifx signed then "signed char" else "unsigned char";
        case 2; return ifx signed then "short" else "unsigned short";
        case 4; return ifx signed then "int" else "unsigned int";
        case 8; return ifx signed then "long long" else "unsigned long long";
    }
    return "";
}

freetype_publish_constants :: () {
    state := context.freetype_recipe;
    for * state.constants {
        if !it.carrier || !it.source_type {
            freetype_failure(sprint("missing value or type carrier for %", it.name));
            continue;
        }
        e := it.carrier;
        source := cast(*Literal) e.enumerates[0].expression;
        value := New(Literal);
        if !value {
            freetype_failure(sprint("could not allocate constant value %", it.name));
            continue;
        }
        value.kind = .LITERAL;
        value.literal_kind = .INTEGER;
        value.raw_value = copy_string(source.raw_value);
        target := freetype_cast_name(it.source_type);
        // Load targets use FT_Int32. Parameter tags use the expression type
        // FT_Tag, not the FT_ULong storage type of FT_Parameter.tag.
        if begins_with(it.name, "FT_LOAD_TARGET_") {
            if it.source_type.size != 4 || !(it.source_type.number_flags & .SIGNED) {
                freetype_failure(sprint("load target % no longer has the FT_Int32 type", it.name));
                continue;
            }
            target = "FT_Int32";
        } else if begins_with(it.name, "FT_PARAM_TAG_") {
            if it.source_type.size != 4 || it.source_type.number_flags & .SIGNED {
                freetype_failure(sprint("parameter tag % no longer has the FT_Tag type", it.name));
                continue;
            }
            target = "FT_Tag";
        }
        cast_expression := New(Type_Cast);
        if !cast_expression {
            freetype_failure(sprint("could not allocate constant cast %", it.name));
            continue;
        }
        cast_expression.kind = .TYPE_CAST;
        cast_expression.type_name = target;
        cast_expression.operand = value;
        published := New(Declaration);
        if !published {
            freetype_failure(sprint("could not allocate constant declaration %", it.name));
            continue;
        }
        published.kind = .MACRO_DEFINITION;
        published.name = it.name;
        published.output_name = it.name;
        published.type = it.source_type;
        published.expression = cast_expression;
        array_add(*context.generator.global_scope.members, published);
    }
}
