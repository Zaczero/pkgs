// Output names, which the visitor sees and may change, and the stripping and
// library resolution that follow the visitor.

#scope_module

name_declarations :: (generation: *Generator_State) {
    members := generation.generator.global_scope.members;
    for members name_declaration(generation, it, true);
    // Namespace containers also print into the global scope. Reserve all
    // unscoped names first, even those declared after a nested type.
    occupied: Name_Map;
    occupied.allocator = generation.allocator;
    defer dispose_name_map(*occupied);
    scoped: [..] *Declaration;
    scoped.allocator = generation.allocator;
    defer array_free(scoped);
    if !reserve_global_names(generation, members, *occupied, *scoped) return;
    serial := 1;
    for tag: scoped {
        info := info_of(generation, tag);
        candidate := tag.output_name;
        if info.flattened_tag || !candidate || map_contains(*occupied, candidate) {
            scope := info.source_context.lookup_scope;
            prefix: String_Builder;
            defer free_buffers(*prefix);
            for byte: scope {
                if byte == #char ":" continue;
                append(*prefix, byte);
                if it_index + 1 < scope.count && scope[it_index+1] == #char ":" append(*prefix, "_");
            }
            if scope.count append(*prefix, "_");
            append(*prefix, ifx tag.output_name then tag.output_name else "Enum");
            candidate = graph_builder_string(generation, *prefix);
        }
        tag.output_name = reserve_unique_name(generation, *occupied, candidate, *serial);
        if tag.kind == .ENUM {
            e := cast(*Enum) tag;
            e.flags &= ~Enum.Enum_Flags.IS_ANONYMOUS;
        }
    }
}

reserve_global_names :: (generation: *Generator_State, members: [] *Declaration, occupied: *Name_Map, scoped: *[..] *Declaration) -> bool {
    for decl: members {
        if decl.kind == .NAMESPACE {
            if !reserve_global_names(generation, (cast(*Namespace) decl).declarations, occupied, scoped) return false;
            continue;
        }
        info := info_of(generation, decl);
        if info && (info.flattened_tag || (info.source_context.lookup_scope && (decl.kind == .STRUCT || decl.kind == .ENUM))) {
            array_add(scoped, decl);
        } else if decl.output_name {
            if !reserve_output_name(generation, occupied, decl.output_name) return false;
        } else if decl.kind == .ENUM {
            for (cast(*Enum) decl).enumerates if !reserve_output_name(generation, occupied, it.output_name) return false;
        }
    }
    return generation.success;
}

reserve_output_name :: (
    generation: *Generator_State,
    occupied: *Name_Map,
    name: string,
) -> bool {
    if !name return generation.success;
    if !map_set(occupied, name, null) {
        report_error(generation, "Bindings_Generator: could not reserve an output name.");
        return false;
    }
    return true;
}

// Called only for a declaration that actually emits a global name. A visitor
// may have changed it since automatic naming. Preserve Jai function overloads.
claim_printed_name :: (generation: *Generator_State, plan: *Generation_Draft, decl: *Declaration) -> bool {
    if !decl.output_name return true;
    prior := cast(*Declaration) map_find(*plan.printed_names, decl.output_name);
    if prior {
        if prior.kind == .FUNCTION && decl.kind == .FUNCTION return true;
        report_error(generation, "Bindings_Generator: conflicting output name % for % (line %) and % (line %). Rename one in the visitor.", decl.output_name, prior.name, prior.location.line, decl.name, decl.location.line);
        return false;
    }
    if !map_set(*plan.printed_names, decl.output_name, decl) {
        report_error(generation, "Bindings_Generator: could not track emitted names.");
        return false;
    }
    return true;
}

reserve_unique_name :: (generation: *Generator_State, occupied: *Name_Map, base: string, serial: *s64) -> string {
    candidate := base;
    while map_contains(occupied, candidate) {
        candidate = copy_graph_string(generation, tprint("%_%", base, serial.*));
        serial.* += 1;
    }
    if !reserve_output_name(generation, occupied, candidate) return "";
    return candidate;
}

name_declaration :: (generation: *Generator_State, decl: *Declaration, global: bool) {
    options := *generation.generator.options;
    if global && decl.name decl.output_name = safe_identifier(generation, strip_global_prefix(generation, decl.name));

    if decl.kind == {
        case .STRUCT;
            s := cast(*Struct) decl;
            escaped := false;
            for s.declarations {
                if it.kind == .DECLARATION {
                    it.output_name = safe_identifier(generation, it.name);
                    if it.name != it.output_name escaped = true;
                }
                else if it.kind == .STRUCT name_declaration(generation, it, false);
                else if it.kind == .FUNCTION name_function_arguments(generation, it);
            }
            if escaped {
                occupied: Name_Map;
                occupied.allocator = generation.allocator;
                defer dispose_name_map(*occupied);
                for s.declarations if it.name == it.output_name && it.output_name
                    if !reserve_output_name(generation, *occupied, it.output_name) return;
                serial := 1;
                for s.declarations if it.name != it.output_name
                    it.output_name = reserve_unique_name(generation, *occupied, it.output_name, *serial);
            }
        case .ENUM;
            name_enum_values(generation, cast(*Enum) decl);
        case .FUNCTION;
            decl.output_name = safe_identifier(generation, decl.output_name);
            name_function_arguments(generation, decl);
        case .TYPEDEF;
            name_function_type_arguments(generation, decl.type);
        case .DECLARATION;
            decl.output_name = safe_identifier(generation, decl.output_name);
            name_function_type_arguments(generation, decl.type);
        case .MACRO_DEFINITION;
            decl.output_name = safe_identifier(generation, decl.output_name);
        case .NAMESPACE;
            n := cast(*Namespace) decl;
            for n.declarations name_declaration(generation, it, true);
    }
}

name_function_arguments :: (generation: *Generator_State, decl: *Declaration) {
    if decl.type name_function_type_arguments(generation, decl.type);
}

// Arguments of a procedure type, wherever it appears: a function, a function
// pointer field, a typedef.
name_function_type_arguments :: (generation: *Generator_State, type: *CType) {
    function_type: *Function_Type;
    if type.type_of_function function_type = type.type_of_function;
    else if type.pointer_to && type.pointer_to.type_of_function function_type = type.pointer_to.type_of_function;
    if !function_type return;
    unnamed := 0;
    for function_type.arguments {
        if it.name {
            it.output_name = safe_identifier(generation, it.name);
        } else {
            it.output_name = copy_graph_string(
                generation, tprint("unknown%", unnamed),
            );
            unnamed += 1;
        }
        name_function_type_arguments(generation, it.type);
    }
}

strip_global_prefix :: (generation: *Generator_State, name: string) -> string {
    longest := "";
    for generation.generator.options.strip_prefixes {
        if it.count > longest.count && name.count > it.count && begins_with(name, it) longest = it;
    }
    if !longest return name;
    stripped := slice(name, longest.count, name.count - longest.count);
    if is_digit(stripped[0])
        return copy_graph_string(generation, tprint("_%", stripped));
    return stripped;
}

name_enum_values :: (generation: *Generator_State, e: *Enum) {
    options := *generation.generator.options;
    for e.enumerates it.output_name = it.name;
    if !options.strip_enum_prefixes || !e.enumerates.count return;

    prefix := "";
    if e.name {
        // Values spelled with their enum's name in front: TSQuantifierZero,
        // ImGuiWindowFlags_NoTitleBar.
        all_match := true;
        for e.enumerates {
            if !begins_with(it.name, e.name) || it.name.count == e.name.count { all_match = false; break; }
        }
        if all_match {
            prefix = e.name;
            all_underscored := true;
            for e.enumerates {
                if it.name[prefix.count] != #char "_" || it.name.count == prefix.count + 1 { all_underscored = false; break; }
            }
            if all_underscored prefix = slice(e.enumerates[0].name, 0, e.name.count + 1);
        }
    }

    if !prefix && options.auto_detect_enum_prefixes && e.enumerates.count > 1 {
        common := e.enumerates[0].name;
        for e.enumerates {
            length := 0;
            while length < common.count && length < it.name.count && common[length] == it.name[length] length += 1;
            common.count = length;
        }
        // Cut back to a word boundary, and never consume a whole name.
        while common.count && common[common.count - 1] != #char "_" common.count -= 1;
        for e.enumerates if it.name.count == common.count { common.count = 0; break; }
        prefix = common;
    }

    if !prefix return;
    for e.enumerates {
        stripped := slice(it.name, prefix.count, it.name.count - prefix.count);
        if is_digit(stripped[0])
            stripped = copy_graph_string(generation, tprint("_%", stripped));
        it.output_name = safe_identifier(generation, stripped);
    }
}

JAI_KEYWORDS :: string.[
    "if", "ifx", "then", "else", "case", "for", "while", "break", "continue", "return", "defer",
    "using", "cast", "xx", "struct", "union", "enum", "enum_flags", "null", "true", "false",
    "inline", "no_inline", "context", "push_context", "size_of", "type_of", "type_info",
    "it", "it_index", "remove", "operator", "interface", "string", "bool", "void", "int", "float",
    "float32", "float64", "u8", "u16", "u32", "u64", "s8", "s16", "s32", "s64", "Type", "Any", "Code",
];

safe_identifier :: (generation: *Generator_State, name: string) -> string {
    if !name return name;
    for JAI_KEYWORDS
        if name == it return copy_graph_string(generation, tprint("_%", name));
    return name;
}

// Everything the visitor may have influenced is settled here: which
// declarations survive, and which library each foreign one comes from.
resolve_libraries_and_strip :: (generation: *Generator_State) {
    for generation.generator.global_scope.members resolve_declaration(generation, it);
}

resolve_declaration :: (generation: *Generator_State, decl: *Declaration) {
    generator := generation.generator;
    options := *generator.options;
    if decl.decl_flags & .OMIT_FROM_OUTPUT return;

    if decl.kind == .NAMESPACE {
        n := cast(*Namespace) decl;
        for n.declarations resolve_declaration(generation, it);
        return;
    }
    if decl.kind == .STRUCT {
        s := cast(*Struct) decl;
        for s.declarations {
            if it.kind == .FUNCTION || (it.kind == .DECLARATION && it.foreign_name) resolve_declaration(generation, it);
        }
        return;
    }

    is_function := decl.kind == .FUNCTION;
    is_variable := decl.kind == .DECLARATION && decl.foreign_name;
    if !is_function && !is_variable return;

    if is_function {
        if (decl.decl_flags & .IS_INLINE) && (options.strip_flags & .INLINED_FUNCTIONS) {
            report_stripped(generation, decl, .INLINED_FUNCTIONS, "it is inline");
            decl.decl_flags |= .OMIT_FROM_OUTPUT;
            return;
        }
        function_type := decl.type.type_of_function;
        if function_type && (function_type.flags & .HAS_VA_LIST) && (options.strip_flags & .FUNCTIONS_WITH_VALIST) {
            report_stripped(generation, decl, .FUNCTIONS_WITH_VALIST, "it takes a va_list");
            decl.decl_flags |= .OMIT_FROM_OUTPUT;
            return;
        }
    }

    if !decl.foreign_name return;
    decl.library_index = -1;
    for * generation.library_symbols {
        if it_index >= generator.libraries.count break;
        if map_contains(it, decl.foreign_name) {
            decl.library_index = it_index;
            break;
        }
    }
    if decl.library_index < 0 {
        // A script or unindexed archive can have a path without a known
        // export set. Prefer affirmative matches, then the first unknown.
        for generator.libraries {
            if it_index >= generation.library_symbols.count || !generation.library_symbols[it_index].exports_known {
                decl.library_index = it_index;
                break;
            }
        }
    }
    if decl.library_index < 0 && (options.strip_flags & .SYMBOLS_WITH_UNKNOWN_FOREIGN_LIBS) {
        report_stripped(generation, decl, .SYMBOLS_WITH_UNKNOWN_FOREIGN_LIBS, "its symbol is in none of the libraries; check libraries and library_search_paths");
        decl.decl_flags |= .OMIT_FROM_OUTPUT;
    }
}
