// C syntax admission and the public type dependencies retained by expressions.
#scope_module

Macro_Input :: struct {
    cursor: CXCursor;
    name: string;
}

type_lookup_found :: (declaration: *Declaration) -> Type_Lookup_Result {
    return .{
        status = .FOUND,
        declaration = declaration,
        type = ifx declaration then declaration.type else null,
    };
}

type_lookup_c_type :: (name: string, type: *CType) -> Type_Lookup_Result {
    return .{status = .FOUND, type = type, rendered_name = name};
}

type_lookup_absent :: () -> Type_Lookup_Result {
    return .{status = .ABSENT};
}

type_lookup_blocked :: () -> Type_Lookup_Result {
    return .{status = .BLOCKED};
}

type_lookup_ambiguous :: () -> Type_Lookup_Result {
    return .{status = .AMBIGUOUS};
}

type_lookup_malformed :: () -> Type_Lookup_Result {
    return .{status = .MALFORMED};
}

type_lookup_allocation_failed :: (cause: string) -> Type_Lookup_Result {
    return .{.ALLOCATION_FAILED, cause = cause};
}

release_source_type_index :: (index: *Source_Type_Index) {
    dispose_name_map(*index.by_qualified_name);
    dispose_name_map(*index.by_tag_qualified_name);
    dispose_name_map(*index.enum_values_by_qualified_name);
    dispose_name_map(*index.pending_values_by_name);
    dispose_name_map(*index.values_by_qualified_name);
    array_free(index.rows);
    array_free(index.enum_values);
    array_free(index.values);
    index.* = .{allocator = index.allocator};
}

source_type_qualified_name :: (generation: *Generator_State, cursor: CXCursor, name: string) -> string {
    enclosing: [..] string;
    enclosing.allocator = generation.allocator;
    defer array_free(enclosing);
    parent := clang_getCursorSemanticParent(cursor);
    while !is_null_cursor(parent) {
        kind := clang_getCursorKind(parent);
        if kind != .Namespace && kind != .StructDecl && kind != .UnionDecl && kind != .ClassDecl && kind != .EnumDecl break;
        parent_name := take_operation_string(generation, clang_getCursorSpelling(parent));
        if !generation.success return "";
        if parent_name && !add_graph_items(generation, *enclosing, parent_name) return "";
        parent = clang_getCursorSemanticParent(parent);
    }
    if !generation.success return "";
    if !enclosing.count return name;
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    index := enclosing.count;
    while index > 0 {
        index -= 1;
        if builder_string_length(*builder) append(*builder, "::");
        append(*builder, enclosing[index]);
    }
    append(*builder, "::");
    append(*builder, name);
    return operation_builder_string(generation, *builder);
}

// Each namespace owns its ambiguity: a C++ tag also enters ordinary lookup,
// but an ordinary collision must not invalidate an explicit tag. An occupied
// null slot means distinct owners, even if a later row redeclares one of them.
index_source_type_name :: (map: *Name_Map, row: *Source_Type_Row) -> bool {
    value, found := map_find(map, row.qualified_name);
    if !found return map_set(map, row.qualified_name, row);
    first := cast(*Source_Type_Row) value;
    if !first || (row.usr && first.usr == row.usr) return true;

    // As in get_typedef, `typedef enum T {...} T` names the tag itself.
    // Keep the alias for ordinary lookup, regardless of traversal order.
    first_alias := first.kind == .TypedefDecl || first.kind == .TypeAliasDecl;
    row_alias := row.kind == .TypedefDecl || row.kind == .TypeAliasDecl;
    if first_alias != row_alias && !is_null_cursor(first.cursor) && !is_null_cursor(row.cursor) {
        alias := ifx first_alias then first else row;
        tag := ifx first_alias then row else first;
        target := clang_getTypeDeclaration(strip_elaboration(clang_getTypedefDeclUnderlyingType(alias.cursor)));
        if clang_equalCursors(clang_getCanonicalCursor(target), clang_getCanonicalCursor(tag.cursor)) != 0
            return map_set(map, row.qualified_name, alias);
    }
    return map_set(map, row.qualified_name, null);
}

index_source_type_row :: (generation: *Generator_State, index: *Source_Type_Index, row: *Source_Type_Row) -> bool {
    tag := row.kind == .EnumDecl || row.kind == .StructDecl
        || row.kind == .UnionDecl || row.kind == .ClassDecl;
    if tag && !index_source_type_name(*index.by_tag_qualified_name, row) {
        report_error(generation, "Bindings_Generator: could not index a qualified C tag name.");
        return false;
    }
    ordinary := row.kind == .TypedefDecl || row.kind == .TypeAliasDecl
        || (generation.parse.cxx_input && tag);
    if ordinary && !index_source_type_name(*index.by_qualified_name, row) {
        report_error(generation, "Bindings_Generator: could not index a qualified C type name.");
        return false;
    }
    return true;
}

build_source_type_index :: (
    generation: *Generator_State,
    cursors: [] CXCursor,
    index: *Source_Type_Index,
) -> bool {
    index.allocator = generation.allocator;
    index.by_qualified_name.allocator = generation.allocator;
    index.by_tag_qualified_name.allocator = generation.allocator;
    index.enum_values_by_qualified_name.allocator = generation.allocator;
    index.values_by_qualified_name.allocator = generation.allocator;
    index.rows.allocator = generation.allocator;
    index.enum_values.allocator = generation.allocator;
    index.values.allocator = generation.allocator;
    for cursors {
        cursor := it;
        name := take_operation_string(generation, clang_getCursorSpelling(cursor));
        if !generation.success return false;
        usr := cursor_usr(generation, cursor);
        if !generation.success return false;
        row: Source_Type_Row;
        row.name = name;
        row.qualified_name = source_type_qualified_name(generation, cursor, name);
        if !generation.success return false;
        separator := -1;
        for i: 0..row.qualified_name.count - 1
            if row.qualified_name[i] == #char ":" && i + 1 < row.qualified_name.count
                && row.qualified_name[i + 1] == #char ":"
            {
                separator = i;
            }
        if separator >= 0 row.lookup_scope = slice(row.qualified_name, 0, separator);
        row.cursor = cursor;
        row.usr = usr;
        row.kind = clang_getCursorKind(cursor);
        array_add(*index.rows, row);
    }

    // Rows stop moving before either category index stores pointers into them.
    for * index.rows if !index_source_type_row(generation, index, it) return false;

    // Enumerators retain their owner, not a pointer to a loop-local copy.
    for * enum_row: index.rows {
        if enum_row.kind != .EnumDecl continue;
        scoped := generation.parse.cxx_input && clang_EnumDecl_isScoped(enum_row.cursor) != 0;
        for children_of(generation, enum_row.cursor) {
            if !generation.success return false;
            if clang_getCursorKind(it) != .EnumConstantDecl continue;
            member_name := take_operation_string(generation, clang_getCursorSpelling(it));
            member_usr := cursor_usr(generation, it);
            if !generation.success return false;
            visible_scope := ifx scoped then enum_row.qualified_name else enum_row.lookup_scope;
            qualified_member := ifx visible_scope
                then format_operation_string(generation, "%::%", visible_scope, member_name)
                else member_name;
            if !generation.success return false;
            array_add(*index.enum_values, .{
                name = member_name,
                qualified_name = qualified_member,
                usr = member_usr,
                cursor = it,
                enum_owner = enum_row,
            });
            if generation.parse.cxx_input && !scoped {
                enum_qualified_member := format_operation_string(
                    generation, "%::%", enum_row.qualified_name, member_name,
                );
                if !generation.success return false;
                array_add(*index.enum_values, .{
                    name = member_name,
                    qualified_name = enum_qualified_member,
                    usr = member_usr,
                    cursor = it,
                    enum_owner = enum_row,
                });
            }
        }
    }
    if !generation.success return false;
    for * index.enum_values {
        if !index_source_value_name(*index.enum_values_by_qualified_name, it.qualified_name, it) {
            report_error(generation, "Bindings_Generator: could not index a source enumerator.");
            return false;
        }
    }
    return generation.success;
}

// Only a unique owner is usable. Once two different USRs share a qualified
// name, later redeclarations cannot disambiguate it. An occupied null slot
// represents that answer without building and searching an overload chain.
index_source_value_name :: (map: *Name_Map, name: string, row: *$Row) -> bool {
    value, found := map_find(map, name);
    if !found return map_set(map, name, row);
    first := cast(*Row) value;
    if !first || first.usr == row.usr return true;
    return map_set(map, name, null);
}

// Use the last component even for spellings containing :: (e.g. conversion
// operators). Qualification can only prepend scopes, never change this key.
source_value_leaf :: (name: string) -> string {
    separator := find_index_from_right(name, #char ":");
    if separator < 0 return name;
    return slice(name, separator + 1, name.count - separator - 1);
}

build_source_value_index :: (
    generation: *Generator_State,
    cursors: [] CXCursor,
    index: *Source_Type_Index,
) -> bool {
    index.pending_values_by_name.allocator = generation.allocator;
    for cursor: cursors {
        name := take_operation_string(generation, clang_getCursorSpelling(cursor));
        if !generation.success return false;
        if name array_add(*index.values, .{name = name, cursor = cursor, kind = cursor.kind});
    }
    // Link stable rows in traversal order. Retain all names, including
    // system headers, for source lookup and anonymous body name reservation.
    for <* index.values {
        key := source_value_leaf(it.name);
        it.next = cast(*Source_Value_Row) map_find(*index.pending_values_by_name, key);
        if !map_set(*index.pending_values_by_name, key, it) {
            report_error(generation, "Bindings_Generator: could not index source value declarations.");
            return false;
        }
    }
    return generation.success;
}

// Most probes miss even by spelling. Resolve semantic (not lexical) parents
// and canonical identities just once for each spelling that is requested.
qualify_source_values :: (generation: *Generator_State, index: *Source_Type_Index, name: string) -> bool {
    if !generation.success return false;
    key := source_value_leaf(name);
    row := cast(*Source_Value_Row) map_find(*index.pending_values_by_name, key);
    if !row return true;
    while row {
        qualified := source_type_qualified_name(generation, row.cursor, row.name);
        row.usr = cursor_usr(generation, row.cursor);
        if !generation.success return false;
        if !index_source_value_name(*index.values_by_qualified_name, qualified, row) {
            report_error(generation, "Bindings_Generator: could not index qualified source values.");
            return false;
        }
        row = row.next;
    }
    return map_set(*index.pending_values_by_name, key, null);
}

source_value_lookup_from_map :: (
    map: *Name_Map,
    name: string,
) -> *Source_Value_Row, Type_Lookup_Status {
    value, found := map_find(map, name);
    if !found return null, .ABSENT;
    row := cast(*Source_Value_Row) value;
    if !row return null, .AMBIGUOUS;
    return row, .FOUND;
}

source_value_lookup :: (
    generation: *Generator_State,
    index: *Source_Type_Index,
    name: string,
    lookup_scope: string = "",
) -> row: *Source_Value_Row, status: Type_Lookup_Status {
    if !qualify_source_values(generation, index, name) return null, .ALLOCATION_FAILED;
    if contains(name, "::") {
        qualified := name;
        if begins_with(qualified, "::") qualified = slice(qualified, 2, qualified.count - 2);
        return source_value_lookup_from_map(*index.values_by_qualified_name, qualified);
    }
    current := lookup_scope;
    while current {
        candidate_builder: String_Builder;
        candidate_builder.allocator = temp;
        defer free_buffers(*candidate_builder);
        append(*candidate_builder, current);
        append(*candidate_builder, "::");
        append(*candidate_builder, name);
        if candidate_builder.failed {
            report_error(generation, "Bindings_Generator: could not build a scoped source value lookup.");
            return null, .ALLOCATION_FAILED;
        }
        qualified := finish_builder_with_allocator(*candidate_builder, temp);
        row, status := source_value_lookup_from_map(
            *index.values_by_qualified_name, qualified,
        );
        if status != .ABSENT return row, status;
        separator := -1;
        if current.count >= 2 for i: 0..current.count - 2
            if current[i] == #char ":" && current[i + 1] == #char ":" separator = i;
        if separator < 0 break;
        current = slice(current, 0, separator);
    }
    return source_value_lookup_from_map(*index.values_by_qualified_name, name);
}

source_type_lookup_from_map :: (map: *Name_Map, name: string) -> Type_Lookup_Result {
    value, found := map_find(map, name);
    if !found return type_lookup_absent();
    if !value return type_lookup_ambiguous();
    owner := cast(*Source_Type_Row) value;
    result: Type_Lookup_Result;
    result.status = .FOUND;
    result.source_owner = owner;
    result.source_type = source_type_for_row(owner);
    return result;
}

source_type_for_row :: (row: *Source_Type_Row) -> CXType {
    if !row || is_null_cursor(row.cursor) return .{};
    if row.kind == .TypedefDecl || row.kind == .TypeAliasDecl {
        return clang_getTypedefDeclUnderlyingType(row.cursor);
    }
    if row.kind == .StructDecl || row.kind == .UnionDecl
        || row.kind == .ClassDecl || row.kind == .EnumDecl
    {
        return clang_getCursorType(row.cursor);
    }
    return .{};
}

source_type_lookup :: (
    generation: *Generator_State,
    index: *Source_Type_Index,
    name: string,
    lookup_scope: string = "",
) -> Type_Lookup_Result {
    if contains(name, "::") {
        qualified := name;
        if begins_with(qualified, "::") qualified = slice(qualified, 2, qualified.count - 2);
        return source_type_lookup_from_map(*index.by_qualified_name, qualified);
    }
    current := lookup_scope;
    while current {
        candidate_builder: String_Builder;
        candidate_builder.allocator = temp;
        defer free_buffers(*candidate_builder);
        append(*candidate_builder, current);
        append(*candidate_builder, "::");
        append(*candidate_builder, name);
        if candidate_builder.failed {
            report_error(generation, "Bindings_Generator: could not build a scoped source type lookup.");
            return type_lookup_allocation_failed("could not build a scoped source type lookup.");
        }
        candidate := finish_builder_with_allocator(*candidate_builder, temp);
        selected := source_type_lookup_from_map(*index.by_qualified_name, candidate);
        if selected.status != .ABSENT return selected;
        separator := -1;
        if current.count >= 2 {
            for i: 0..current.count - 2
                if current[i] == #char ":" && current[i + 1] == #char ":" separator = i;
        }
        if separator < 0 break;
        current = slice(current, 0, separator);
    }
    return source_type_lookup_from_map(*index.by_qualified_name, name);
}

source_type_lookup_enum_tag :: (
    generation: *Generator_State,
    index: *Source_Type_Index,
    name: string,
    lookup_scope: string = "",
) -> Type_Lookup_Result {
    if contains(name, "::") {
        qualified := name;
        if begins_with(qualified, "::") qualified = slice(qualified, 2, qualified.count - 2);
        result := source_type_lookup_from_map(*index.by_tag_qualified_name, qualified);
        if result.status == .FOUND && result.source_owner.kind != .EnumDecl return type_lookup_absent();
        return result;
    }
    current := lookup_scope;
    while current {
        candidate_builder: String_Builder;
        candidate_builder.allocator = temp;
        defer free_buffers(*candidate_builder);
        append(*candidate_builder, current);
        append(*candidate_builder, "::");
        append(*candidate_builder, name);
        if candidate_builder.failed {
            report_error(generation, "Bindings_Generator: could not build a scoped source tag lookup.");
            return type_lookup_allocation_failed("could not build a scoped source tag lookup.");
        }
        candidate := finish_builder_with_allocator(*candidate_builder, temp);
        result := source_type_lookup_from_map(*index.by_tag_qualified_name, candidate);
        if result.status == .FOUND && result.source_owner.kind != .EnumDecl result = type_lookup_absent();
        if result.status != .ABSENT return result;
        separator := -1;
        if current.count >= 2 {
            for i: 0..current.count - 2
                if current[i] == #char ":" && current[i + 1] == #char ":" separator = i;
        }
        if separator < 0 break;
        current = slice(current, 0, separator);
    }
    result := source_type_lookup_from_map(*index.by_tag_qualified_name, name);
    if result.status == .FOUND && result.source_owner.kind != .EnumDecl return type_lookup_absent();
    return result;
}

source_type_lookup_tag :: (
    generation: *Generator_State,
    index: *Source_Type_Index,
    name: string,
    lookup_scope: string = "",
) -> Type_Lookup_Result {
    if contains(name, "::") {
        qualified := name;
        if begins_with(qualified, "::") qualified = slice(qualified, 2, qualified.count - 2);
        return source_type_lookup_from_map(*index.by_tag_qualified_name, qualified);
    }
    current := lookup_scope;
    while current {
        qualified := format_operation_string(generation, "%::%", current, name);
        if !generation.success return type_lookup_allocation_failed("could not qualify a scoped C tag.");
        selected := source_type_lookup_from_map(*index.by_tag_qualified_name, qualified);
        if selected.status != .ABSENT return selected;
        separator := -1;
        if current.count >= 2 for i: 0..current.count - 2
            if current[i] == #char ":" && current[i + 1] == #char ":" separator = i;
        if separator < 0 break;
        current = slice(current, 0, separator);
    }
    return source_type_lookup_from_map(*index.by_tag_qualified_name, name);
}

source_enum_value_from_map :: (
    map: *Name_Map,
    name: string,
) -> *Source_Enum_Value_Row, Type_Lookup_Status {
    value, found := map_find(map, name);
    if !found return null, .ABSENT;
    row := cast(*Source_Enum_Value_Row) value;
    if !row return null, .AMBIGUOUS;
    return row, .FOUND;
}

source_enum_value_lookup :: (
    generation: *Generator_State,
    index: *Source_Type_Index,
    name: string,
    lookup_scope: string = "",
) -> row: *Source_Enum_Value_Row, status: Type_Lookup_Status {
    if contains(name, "::") {
        qualified := name;
        if begins_with(qualified, "::") qualified = slice(qualified, 2, qualified.count - 2);
        return source_enum_value_from_map(*index.enum_values_by_qualified_name, qualified);
    }
    current := lookup_scope;
    while current {
        candidate_builder: String_Builder;
        candidate_builder.allocator = temp;
        defer free_buffers(*candidate_builder);
        append(*candidate_builder, current);
        append(*candidate_builder, "::");
        append(*candidate_builder, name);
        if candidate_builder.failed {
            report_error(generation, "Bindings_Generator: could not build a scoped source enumerator lookup.");
            return null, .ALLOCATION_FAILED;
        }
        candidate := finish_builder_with_allocator(*candidate_builder, temp);
        row, status := source_enum_value_from_map(*index.enum_values_by_qualified_name, candidate);
        if status != .ABSENT return row, status;
        separator := -1;
        if current.count >= 2 {
            for i: 0..current.count - 2
                if current[i] == #char ":" && current[i + 1] == #char ":" separator = i;
        }
        if separator < 0 break;
        current = slice(current, 0, separator);
    }
    return source_enum_value_from_map(*index.enum_values_by_qualified_name, name);
}

source_type_is_global_unqualified :: (row: *Source_Type_Row, name: string) -> bool {
    return row && !contains(name, "::") && !row.lookup_scope && row.qualified_name == row.name;
}

collect_user_macro_roots :: (generation: *Generator_State, children: [] CXCursor, roots: *[..] string) {
    // libclang attaches preprocessing cursors to the translation unit, not
    // the C/C++ declaration enclosing their spelling location.
    for child: children {
        kind := child.kind;
        if kind != .MacroDefinition && kind != .MacroExpansion continue;
        if !is_user_cursor(generation, child) continue;
        if kind == .MacroExpansion {
            // A user initializer can directly use a system recipe whose
            // dependencies are not otherwise reachable (e.g. FLT_MAX).
            // Querying that closure must not make its declarations public.
            definition := clang_getCursorReferenced(child);
            if definition.kind != .MacroDefinition || is_user_cursor(generation, definition) continue;
        }
        name := take_operation_string(generation, clang_getCursorSpelling(child));
        if !generation.success return;
        array_add(roots, name);
    }
}

// A skipped function body does not imply an empty declarator. Keep looking
// for nested declarations, but do not allocate child buffers for parameters
// and type references that cannot contribute source index rows.
collect_source_child :: (child: CXCursor, parent: CXCursor, data: CXClientData) -> CXChildVisitResult #c_call {
    if child.kind != .ParmDecl && child.kind != .TypeRef collect_cursor(child, data);
    return .Continue;
}

collect_c_type_inputs :: (
    generation: *Generator_State, children: [] CXCursor, types: *[..] CXCursor, values: *[..] CXCursor,
) {
    pending: [..] CXCursor;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    while generation.success {
        scope := children;
        nested := pending.count > 0;
        if nested {
            cursor := pending[pending.count - 1];
            pending.count -= 1;
            scope = collect_clang_observations(generation, CXCursor, cursor, collect_source_child);
        }
        defer if nested free(scope.data, generation.allocator);
        for child: scope {
            kind := child.kind;
            if kind == .LinkageSpec || kind == .Namespace || kind == .StructDecl
                || kind == .UnionDecl || kind == .ClassDecl || kind == .FunctionDecl
                || kind == .CXXMethod
            {
                array_add(*pending, child);
            }
            if kind == .FunctionDecl || kind == .CXXMethod
                || kind == .VarDecl || kind == .FieldDecl
            {
                array_add(values, child);
            }
            if kind == .TypedefDecl || kind == .TypeAliasDecl
                || kind == .StructDecl || kind == .ClassDecl || kind == .UnionDecl || kind == .EnumDecl {
                array_add(types, child);
            }
        }
        if !pending.count return;
    }
}

c_input_is_typename :: (generation: *Generator_State, input_by_name: *Name_Map, types: *Source_Type_Index, name: string) -> bool {
    seen: Name_Map;
    seen.allocator = generation.allocator;
    defer dispose_name_map(*seen);
    while true {
        if c_extended_scalar_type_reason(name) return true;
        keyword := c_keyword_type(generation, name);
        if keyword.status == .FOUND return true;
        input_value, has_macro := map_find(input_by_name, name);
        if has_macro {
            input := cast(*Macro_Input) input_value;
            if clang_Cursor_isMacroFunctionLike(input.cursor) == 0 {
                if map_contains(*seen, name) return false;
                if !map_set(*seen, name, null) {
                    report_error(generation, "Bindings_Generator: could not track typename macro aliases.");
                    return false;
                }
                words: [..] string;
                words.allocator = generation.allocator;
                defer array_free(words);
                effective := c_effective_macro(generation, name);
                if effective && !effective.function_like {
                    expanded_tokens: [..] Macro_Token;
                    expanded_tokens.allocator = generation.allocator;
                    expansion := expand_c_macro_tokens(generation, effective, *expanded_tokens);
                    if expansion.status != .VALUE {
                        array_free(expanded_tokens);
                        return false;
                    }
                    for expanded_tokens {
                        if it.kind != .Identifier && it.kind != .Keyword && it.text != "::" {
                            array_free(expanded_tokens);
                            return false;
                        }
                        array_add(*words, it.text);
                    }
                    array_free(expanded_tokens);
                } else {
                    tokens: *CXToken;
                    count: u32;
                    clang_tokenize(generation.parse.unit, clang_getCursorExtent(input.cursor), *tokens, *count);
                    defer clang_disposeTokens(generation.parse.unit, tokens, count);
                    if count < 2 return false;
                    for token_index: 1..cast(s64) count - 1 {
                        kind := clang_getTokenKind(tokens[token_index]);
                        token_spelling := take_operation_string(generation, clang_getTokenSpelling(generation.parse.unit, tokens[token_index]));
                        if !generation.success return false;
                        if kind != .Identifier && kind != .Keyword && token_spelling != "::" return false;
                        array_add(*words, token_spelling);
                }
                }
                if !words.count return false;
                spelling_builder: String_Builder;
                spelling_builder.allocator = temp;
                defer free_buffers(*spelling_builder);
                previous: string;
                for words {
                    if it_index && it != "::" && previous != "::" append(*spelling_builder, " ");
                    append(*spelling_builder, it);
                    previous = it;
                }
                spelling := finish_builder_with_allocator(*spelling_builder, temp);
                keyword := c_keyword_type(generation, spelling);
                if keyword.status == .FOUND return true;
                name = spelling;
                continue;
            }
        }
        enum_tag := begins_with(name, "enum ");
        lookup_name := ifx enum_tag then slice(name, 5, name.count - 5) else name;
        type_result := ifx enum_tag
            then source_type_lookup(generation, types, lookup_name)
            else source_type_lookup(generation, types, lookup_name);
        if type_result.status == .FOUND
            return source_type_is_global_unqualified(type_result.source_owner, lookup_name)
                || contains(lookup_name, "::");
        if type_result.status == .AMBIGUOUS {
            report_error(generation, "Bindings_Generator: C typename % has multiple source owners.", name);
        }
        return false;
    }
}

Current_Binding_Row :: struct {
    declaration: *Declaration;
    source_declaration: *Declaration;
    container: *Declaration;
    blocked: bool;
    repeats_owner: bool;
    enum_members_verified: bool;
    Typedef_Form :: enum u8 { UNKNOWN; CHECKING; NORMAL; COMMENT_ONLY; }
    typedef_form: Typedef_Form;
    enum_range: C_Enum_Range;
    next_name: *Current_Binding_Row;
    count: s64;
    last: *Current_Binding_Row;
}

macro_enum_projection_member :: (generator: *Generator, macro: *Declaration) -> *Declaration {
    if !macro || macro.kind != .MACRO_DEFINITION || !(macro.decl_flags & .OMIT_FROM_OUTPUT)
        || !macro.expression || macro.expression.kind != .LITERAL
    {
        return null;
    }
    literal := cast(*Literal) macro.expression;
    member := literal.enum_value;
    if literal.literal_kind != .ENUM || literal.raw_value || !member
        || member.name != macro.name || !member.parent || member.parent.kind != .ENUM
        || literal.enum_type != cast(*Enum) member.parent
    {
        return null;
    }
    for (cast(*Enum) member.parent).enumerates if it == member return member;
    return null;
}

Current_Binding_Walk_Item :: struct {
    declaration: *Declaration;
    container: *Declaration;
    blocked: bool;
}

Current_Bindings :: struct {
    // A name index alone doesn't establish the global dependency closure.
    // Disposing this view (before a callback or admission) loses both;
    // a later signature can rebuild the index but not this guarantee.
    globals_settled: bool;
    // Exact global membership is useful before dependency settlement too.
    // A signature's extra roots and a draft's candidate members can change
    // visibility even when every global declaration is still present.
    roots: enum u8 { EXPLICIT; GLOBAL; }
    // A draft's lookup includes new body owners. Retained type spellings
    // still see the generator's original roots until the draft publishes.
    draft_globals: *Current_Bindings;
    // During signature preparation only: rows contain disjoint parameter
    // declarations. All type owners and typedef memoization live in globals.
    globals: *Current_Bindings;
    // The global view owns the proof. A mixed view can borrow a collector
    // only during the settlement that proves it independent of the locals.
    signature: *Signature_Closure;
    collect: *Signature_Closure;
    by_name: Name_Map;
    by_declaration: Address_Map;
    rows: [..] Current_Binding_Row;
    allocator: Allocator;
    generator: *Generator;
}

C_Type_Use :: enum u8 {
    TYPE_DECLARATION;
    OBJECT_STORAGE;
    // Pointee discovery does not make a missing named owner a required root.
    OBJECT_POINTEE;
    C_PARAMETER;
    C_RESULT;
    CALLABLE;
    JAI_WRAPPER_VALUE;
    VALUE_EXPRESSION;
}

C_Type_Reason :: enum u8 {
    NONE;
    UNSUPPORTED_FORM;
    UNSPELLABLE_SOURCE_TYPE;
    MISSING_LAYOUT;
    INVALID_LAYOUT;
    INVALID_SHAPE;
    UNSUPPORTED_VALUE;
    CPP_EMPTY_VALUE;
    UNSUPPORTED_CALLABLE;
    CYCLE;
    MISSING_OWNER;
    ALLOCATION_FAILURE;
}

C_Type_Result :: struct {
    representation: C_Type_Representation = .VALUE_ABI;
    cause_type: *CType;
    reason: C_Type_Reason;
    path: string;
    failure_declaration: *Declaration;
    source_type: CXType;
}

C_Type_Walk_Item :: struct {
    type: *Emitted_C_Type;
    use: C_Type_Use;
    label: string;
    declaration: *Declaration;
}

C_Type_Walk :: struct {
    generation: *Generator_State;
    generator: *Generator;
    bindings: *Current_Bindings;
    records: *Prepared_C_Record_Builder;
    types: *Emitted_C_Type_Builder;
    allocator: Allocator;
    root: *Declaration;
    failure_declaration: *Declaration;
    stack: [..] C_Type_Walk_Item;
}

Current_Bindings_Build_Result :: struct {
    succeeded: bool;
    cause: string;
}

current_bindings_build_failed :: (cause: string) -> Current_Bindings_Build_Result {
    return .{false, cause};
}

current_bindings_dispose :: (batch: *Current_Bindings) {
    discard_signature_closure(batch);
    dispose_name_map(*batch.by_name);
    dispose_address_map(*batch.by_declaration);
    array_free(batch.rows);
    batch.* = .{allocator = batch.allocator};
}

inline_typedef_body :: (declaration: *Declaration) -> *Struct {
    if declaration.kind != .TYPEDEF || !declaration.output_name
        || declaration.private_jai_type_alias || !declaration.type return null;
    record := declaration.type.type_of_struct;
    if record && struct_type_prints_inline(record) return record;
    return null;
}

current_global_bindings_build :: (
    generation: *Generator_State, batch: *Current_Bindings,
) -> Current_Bindings_Build_Result {
    generator := generation.generator;
    built := current_bindings_build(batch, generator.global_scope.members, generation.allocator, generator);
    if built.succeeded batch.roots = .GLOBAL;
    return built;
}

// Borrow only the same view that a fresh public type lookup would build.
// A split signature has this view; a combined signature need not.
current_global_view :: (batch: *Current_Bindings, generator: *Generator) -> *Current_Bindings {
    if batch && batch.globals batch = batch.globals;
    if batch && batch.draft_globals batch = batch.draft_globals;
    if batch && batch.roots == .GLOBAL && batch.generator == generator return batch;
    return null;
}

current_bindings_build :: (
    batch: *Current_Bindings,
    members: [] *Declaration,
    allocator: Allocator,
    generator: *Generator = null,
) -> Current_Bindings_Build_Result {
    batch.* = .{allocator = allocator, generator = generator};
    batch.by_name.allocator = allocator;
    batch.by_declaration.allocator = allocator;
    batch.rows.allocator = allocator;
    pending: [..] Current_Binding_Walk_Item;
    pending.allocator = allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = allocator;
    defer dispose_address_map(*seen);
    for members {
        item: Current_Binding_Walk_Item;
        item.declaration = it;
        item.container = it.parent;
        array_add(*pending, item);
    }
    while pending.count {
        item := pending[pending.count - 1];
        pending.count -= 1;
        declaration := item.declaration;
        if !declaration continue;
        visit := map_visit(*seen, declaration);
        if visit == .REPEAT continue;
        if visit == .FAILED {
            return current_bindings_build_failed("could not track current declaration membership.");
        }
        row: Current_Binding_Row;
        row.source_declaration = declaration;
        projection := macro_enum_projection_member(batch.generator, declaration);
        row.declaration = ifx projection then projection else declaration;
        row.container = ifx projection then projection.parent else item.container;
        if projection {
            row.blocked = item.blocked
                || (projection.decl_flags & .OMIT_FROM_OUTPUT) != 0
                || !projection.parent
                || (projection.parent.decl_flags & .OMIT_FROM_OUTPUT) != 0;
        } else {
            row.blocked = item.blocked || (declaration.decl_flags & .OMIT_FROM_OUTPUT) != 0;
        }
        array_add(*batch.rows, row);
        blocked := row.blocked;
        if declaration.kind == .NAMESPACE {
            for (cast(*Namespace) declaration).declarations {
                child: Current_Binding_Walk_Item;
                child.declaration = it;
                child.container = declaration;
                child.blocked = blocked;
                array_add(*pending, child);
            }
        } else if !blocked && declaration.kind == .TYPEDEF {
            // A direct anonymous definition is present through its typedef,
            // not a second global root. Named record references are not bodies.
            record := inline_typedef_body(declaration);
            if record {
                ancestry := current_bindings_check_ancestors(batch, cast(*Declaration) record);
                if ancestry.status == .ALLOCATION_FAILED return current_bindings_build_failed(ancestry.cause);
                if ancestry.status == .FOUND
                    array_add(*pending, .{declaration = cast(*Declaration) record, container = record.parent});
            }
        } else if declaration.kind == .ENUM {
            for (cast(*Enum) declaration).enumerates {
                child: Current_Binding_Walk_Item;
                child.declaration = it;
                child.container = declaration;
                child.blocked = blocked;
                array_add(*pending, child);
            }
        }
    }
    // The visited keys are exactly the source declarations. Install row
    // addresses below in the original order, including projections. Keep
    // separate allocations when a custom allocator or debugger can observe.
    if !MEMORY_DEBUGGER_ENABLED && allocator.proc == default_allocator_proc && !allocator.data {
        batch.by_declaration = seen;
        seen = .{};
    }
    // rows no longer grow after their addresses become index values.
    for *batch.rows {
        row := it;
        if !map_set(*batch.by_declaration, row.declaration, row) {
            return current_bindings_build_failed("could not index current declaration membership.");
        }
        if row.source_declaration != row.declaration
            && !map_set(*batch.by_declaration, row.source_declaration, row)
        {
            return current_bindings_build_failed("could not index projected declaration membership.");
        }
        if !row.declaration.name continue;
        value, found := map_find(*batch.by_name, row.declaration.name);
        if found {
            first := cast(*Current_Binding_Row) value;
            candidate := first;
            while candidate {
                if candidate.declaration == row.declaration {
                    // by_name keeps the first row, by_declaration the last.
                    // A macro projection can give them different visibility.
                    row.repeats_owner = true;
                    break;
                }
                candidate = candidate.next_name;
            }
            if row.repeats_owner continue;
            first.count += 1;
            first.last.next_name = row;
            first.last = row;
        } else {
            row.count = 1;
            row.last = row;
            if !map_set(*batch.by_name, row.declaration.name, row) {
                return current_bindings_build_failed("could not index a current declaration name.");
            }
        }
    }
    return .{succeeded = true};
}

// A direct enum root visits its members before the other globals. Verify
// once per binding view that these are ordinary leaves with the same owner
// and visibility in either order. Projected members need the ordered walk.
signature_enum_members_match :: (globals: *Current_Bindings, row: *Current_Binding_Row) -> bool {
    if row.enum_members_verified return true;
    for member: (cast(*Enum) row.declaration).enumerates {
        if !member || !member.name || member.kind != .DECLARATION return false;
        child := cast(*Current_Binding_Row) map_find(*globals.by_declaration, member);
        if !child || child.source_declaration != member || child.repeats_owner
            || child.container != row.declaration
            || child.blocked != (row.blocked || (member.decl_flags & .OMIT_FROM_OUTPUT) != 0)
        {
            return false;
        }
    }
    row.enum_members_verified = true;
    return true;
}

// A full walk visits extra roots first (LIFO). Only split it when the
// additional declarations are ordinary parameters and revisiting an existing
// type cannot change its membership, parent or inherited omission.
function_bindings_build :: (
    generation: *Generator_State, batch: *Current_Bindings,
    extra: [] *Declaration, globals: *Current_Bindings,
) -> Current_Bindings_Build_Result {
    generator := generation.generator;
    members: [..] *Declaration;
    members.allocator = generation.allocator;
    defer array_free(members);
    if globals {
        if !globals.generator {
            built := current_global_bindings_build(generation, globals);
            if !built.succeeded return built;
        }
        disjoint := true;
        for extra {
            row := cast(*Current_Binding_Row) map_find(*globals.by_declaration, it);
            if !row && it.kind == .DECLARATION {
                array_add(*members, it);
                continue;
            }
            if !row || (it.kind != .STRUCT && it.kind != .TYPEDEF && it.kind != .ENUM)
                || row.source_declaration != it || row.declaration != it || row.repeats_owner
                || row.container != it.parent
                || row.blocked != ((it.decl_flags & .OMIT_FROM_OUTPUT) != 0)
                || (it.kind == .ENUM && !signature_enum_members_match(globals, row))
            {
                disjoint = false;
                break;
            }
        }
        if disjoint {
            built := current_bindings_build(batch, members, generation.allocator, generator);
            batch.globals = globals;
            return built;
        }
        members.count = 0;
    }
    for generator.global_scope.members array_add(*members, it);
    for extra array_add(*members, it);
    return current_bindings_build(batch, members, generation.allocator, generator);
}

// Include misses as well as hits. The only possible additions in a split
// view are plain declarations; they can affect unqualified names, qualified
// path components, or exact owner queries. Hash collisions only force a new
// full settlement. Do not retain temporary lookup strings or callback nodes.
Signature_Closure :: struct {
    queries: [64] u64;
    notices: s64;
    sources: Signature_Sources;
}

Signature_Sources :: struct {
    source_identities, placements, projections: s64;
}

signature_sources :: (source: *Parse_State) -> Signature_Sources {
    return .{source.by_usr.count, source.placed.count, source.projection_replacements};
}

// Besides user writes, a source evaluation can acquire new identities,
// place an owner, or replace a previously published expression.
signature_sources_match :: (proof: Signature_Sources, source: *Parse_State) -> bool {
    return proof.source_identities == source.by_usr.count && proof.placements == source.placed.count
        && proof.projections == source.projection_replacements;
}

signature_query_bit :: (proof: *Signature_Closure, hash: u64) -> *u64, u64 {
    WORD_BITS :: size_of(u64) * 8;
    index := (hash / WORD_BITS) % cast(u64) proof.queries.count;
    return *proof.queries[index], cast(u64) 1 << (hash % WORD_BITS);
}

signature_query :: (proof: *Signature_Closure, hash: u64) {
    word, bit := signature_query_bit(proof, hash);
    word.* |= bit;
}

signature_depends_on :: (proof: *Signature_Closure, hash: u64) -> bool {
    word, bit := signature_query_bit(proof, hash);
    return (word.* & bit) != 0;
}

signature_is_disjoint :: (proof: *Signature_Closure, batch: *Current_Bindings) -> bool {
    for * batch.rows {
        if signature_depends_on(proof, hash_name(it.declaration.name))
            || signature_depends_on(proof, hash_address(it.declaration)) return false;
    }
    return true;
}

discard_signature_closure :: (batch: *Current_Bindings) {
    if !batch || !batch.signature return;
    free(batch.signature, batch.allocator);
    batch.signature = null;
}

current_bindings_lookup_name :: (batch: *Current_Bindings, name: string) -> Type_Lookup_Result {
    if batch.collect signature_query(batch.collect, hash_name(name));
    value, found := map_find(*batch.by_name, name);
    if batch.globals {
        if !found return current_bindings_lookup_name(batch.globals, name);
        if map_contains(*batch.globals.by_name, name) return type_lookup_ambiguous();
    }
    if !found return type_lookup_absent();
    row := cast(*Current_Binding_Row) value;
    if row.count != 1 return type_lookup_ambiguous();
    if row.blocked return type_lookup_blocked();
    return type_lookup_found(row.declaration);
}

current_bindings_lookup_qualified_name :: (batch: *Current_Bindings, name: string) -> Type_Lookup_Result {
    if !contains(name, "::") return current_bindings_lookup_name(batch, name);
    spelling := name;
    if begins_with(spelling, "::") spelling = slice(spelling, 2, spelling.count - 2);
    parts := split_temporary(spelling, "::");
    defer free(parts.data, temp);
    if !parts.count return type_lookup_absent();
    container: *Declaration;
    selected: *Declaration;
    for part: parts {
        if batch.collect signature_query(batch.collect, hash_name(part));
        selected = null;
        selected_row: *Current_Binding_Row;
        layer := batch;
        while layer {
            for * layer.rows {
                row := it;
                if row.container != container || row.declaration.name != part continue;
                if selected && selected != row.declaration return type_lookup_ambiguous();
                selected = row.declaration;
                selected_row = row;
            }
            layer = layer.globals;
        }
        if !selected return type_lookup_absent();
        if selected_row.blocked return type_lookup_blocked();
        if it_index + 1 < parts.count {
            if selected.kind != .NAMESPACE && selected.kind != .ENUM && selected.kind != .STRUCT
                return type_lookup_malformed();
            container = selected;
        }
    }
    return type_lookup_found(selected);
}

current_bindings_lookup_owner :: (batch: *Current_Bindings, declaration: *Declaration) -> Type_Lookup_Result {
    // A global owner cannot also be added by a disjoint local view.
    if batch.collect && !map_contains(*batch.globals.by_declaration, declaration)
        signature_query(batch.collect, hash_address(declaration));
    value, found := map_find(*batch.by_declaration, declaration);
    if !found && batch.globals return current_bindings_lookup_owner(batch.globals, declaration);
    if !found return type_lookup_absent();
    candidate := cast(*Current_Binding_Row) value;
    if candidate.source_declaration == declaration && candidate.declaration != declaration {
        if candidate.container != candidate.declaration.parent return type_lookup_malformed();
        if candidate.blocked return type_lookup_blocked();
        return type_lookup_found(candidate.declaration);
    }
    if candidate.container != declaration.parent return type_lookup_malformed();
    if candidate.blocked return type_lookup_blocked();
    return type_lookup_found(declaration);
}

current_source_enum_member :: (
    generation: *Generator_State,
    batch: *Current_Bindings,
    name: string,
) -> Type_Lookup_Result {
    separator := -1;
    if name.count >= 2 {
        for i: 0..name.count - 2 if name[i] == #char ":" && name[i + 1] == #char ":" separator = i;
    }
    if separator < 0 return type_lookup_absent();
    enum_name := slice(name, 0, separator);
    member_name := slice(name, separator + 2, name.count - separator - 2);
    source := source_type_lookup_enum_tag(generation, *generation.parse.source_types, enum_name);
    if source.status != .FOUND || !source.source_owner return source;
    owner := find_by_usr(generation, source.source_owner.usr);
    if !generation.success return type_lookup_allocation_failed("could not resolve the source enum owner.");
    if !owner || owner.kind != .ENUM return type_lookup_absent();
    member: *Declaration;
    for (cast(*Enum) owner).enumerates if it.name == member_name { member = it; break; }
    if !member return type_lookup_absent();
    return current_bindings_lookup_owner(batch, member);
}

current_bindings_select_identifier :: (batch: *Current_Bindings, identifier: *Identifier) -> Type_Lookup_Result {
    if identifier.declaration {
        exact := current_bindings_lookup_owner(batch, identifier.declaration);
        if exact.status == .ALLOCATION_FAILED || exact.status == .BLOCKED
            || exact.status == .MALFORMED
        {
            return exact;
        }
        // A replaced enumerator remains addressable by its original name
        // only within the same still-emitted enum, never an unrelated namesake.
        original := identifier.declaration;
        if exact.status == .ABSENT && original.parent && original.parent.kind == .ENUM
            && original.name == identifier.name && !(original.decl_flags & .OMIT_FROM_OUTPUT)
        {
            exact = current_bindings_lookup_enum_member(batch, original.parent, original.name);
        }
        if exact.status == .FOUND {
            named := current_bindings_lookup_qualified_name(batch, identifier.name);
            if named.status == .ALLOCATION_FAILED return named;
            if named.status == .FOUND && named.declaration != exact.declaration
                return type_lookup_ambiguous();
            return exact;
        }
        return exact;
    }
    named := current_bindings_lookup_qualified_name(batch, identifier.name);
    return named;
}

current_bindings_resolve_type :: (batch: *Current_Bindings, name: string) -> Type_Lookup_Result {
    current := current_bindings_lookup_qualified_name(batch, name);
    if current.status != .FOUND return current;
    return current_bindings_resolve_declaration(batch, current.declaration);
}

current_bindings_lookup_enum_member :: (
    batch: *Current_Bindings,
    owner: *Declaration,
    name: string,
) -> Type_Lookup_Result {
    if !owner || owner.kind != .ENUM return type_lookup_malformed();
    owner_result := current_bindings_lookup_owner(batch, owner);
    if owner_result.status != .FOUND return owner_result;
    selected: *Declaration;
    for (cast(*Enum) owner).enumerates {
        if it.name != name continue;
        if selected && selected != it return type_lookup_ambiguous();
        selected = it;
    }
    if !selected return type_lookup_absent();
    return current_bindings_lookup_owner(batch, selected);
}

current_bindings_resolve_source_owner :: (
    generation: *Generator_State,
    batch: *Current_Bindings,
    owner: *Declaration,
) -> Type_Lookup_Result {
    if !owner return type_lookup_absent();
    source_row: *Source_Type_Row;
    for * generation.parse.source_types.rows {
        row := it;
        candidate := find_by_usr(generation, row.usr);
        if candidate != owner && owner.kind == .STRUCT
            && (row.kind == .StructDecl || row.kind == .ClassDecl
                || row.kind == .UnionDecl)
        {
            record_usr := record_key(generation, row.cursor);
            if !generation.success
                return type_lookup_allocation_failed(
                    "could not resolve the source record owner.",
                );
            candidate = find_by_usr(generation, record_usr);
        }
        if !generation.success
            return type_lookup_allocation_failed(
                "could not resolve the source type owner.",
            );
        if candidate == owner {
            source_row = row;
            break;
        }
    }
    if !generation.success
        return type_lookup_allocation_failed(
            "could not resolve the source type owner.",
        );
    if source_row {
        current := current_bindings_resolve_type(
            batch, source_row.qualified_name,
        );
        if current.status != .ABSENT {
            if current.status == .FOUND && current.declaration == owner
                current.source_owner = source_row;
            else if current.status == .AMBIGUOUS
                current.source_owner = source_row;
            return current;
        }
    }
    current := current_bindings_lookup_owner(batch, owner);
    if current.status == .FOUND current.source_owner = source_row;
    return current;
}

current_bindings_resolve_source_enum :: (
    generation: *Generator_State,
    batch: *Current_Bindings,
    source: *Source_Type_Row,
) -> Type_Lookup_Result {
    if !source || source.kind != .EnumDecl return type_lookup_malformed();
    declaration := find_by_usr(generation, source.usr);
    if !generation.success
        return type_lookup_allocation_failed("could not resolve the source enum owner.");
    current := ifx declaration
        then current_bindings_lookup_owner(batch, declaration)
        else type_lookup_absent();
    if current.status == .ABSENT {
        if declaration {
            current = current_bindings_resolve_source_owner(
                generation, batch, declaration,
            );
        } else {
            current = current_bindings_resolve_type(batch, source.qualified_name);
        }
    }
    if !generation.success
        return type_lookup_allocation_failed("could not resolve the current enum owner.");
    if current.status == .FOUND {
        if !current.declaration || current.declaration.kind != .ENUM
            return type_lookup_malformed();
        current.source_owner = source;
    }
    return current;
}

admit_c_cast_target :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    selected: Type_Lookup_Result,
) -> Type_Lookup_Result {
    if selected.status != .FOUND return selected;
    if !selected.type || !selected.rendered_name {
        selected.status = .MALFORMED;
        if !selected.cause
            selected.cause = "the selected cast type has no exact Jai CType or spelling";
        return selected;
    }
    admission := classify_c_type(
        generation, bindings, selected.type, .VALUE_EXPRESSION,
        selected.declaration,
    );
    if !generation.success {
        return type_lookup_allocation_failed("could not admit a C cast target.");
    }
    if admission.reason == .ALLOCATION_FAILURE {
        return type_lookup_allocation_failed("could not admit a C cast target.");
    }
    if admission.representation != .VALUE_ABI {
        selected.status = .MALFORMED;
        selected.cause = format_operation_string(
            generation, "the selected cast type is not value-admissible: %",
            c_type_reason_name(admission.reason),
        );
    }
    return selected;
}

finish_c_cast_target :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    selected: Type_Lookup_Result,
    admit_value: bool,
) -> Type_Lookup_Result {
    if admit_value return admit_c_cast_target(generation, bindings, selected);
    return selected;
}

// A removed global typedef can be replaced by a visitor. Only a unique,
// current typedef of the same C name can take its place, never an omitted
// owner, another scope, or a declaration with a different source receipt.
current_cast_owner :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    row: *Source_Type_Row, declaration: *Declaration,
) -> Type_Lookup_Result {
    current := current_bindings_lookup_owner(bindings, declaration);
    if current.status != .ABSENT || declaration.kind != .TYPEDEF || declaration.parent
        || !source_type_is_global_unqualified(row, row.name) return current;
    replacement := current_bindings_lookup_name(bindings, row.name);
    if replacement.status != .FOUND return replacement;
    owner := replacement.declaration;
    if owner.kind != .TYPEDEF || owner.parent return type_lookup_malformed();
    info := info_of(generation, owner);
    if info && info.has_source_type return type_lookup_malformed();
    // Do not infer the original C integer rank from a replacement with
    // different geometry, signedness, or a marker-only representation.
    source := declaration.type;
    target := owner.type;
    if !source || !target || !source.number_flags || source.number_flags & .FLOAT
        || source.number_flags != target.number_flags || source.size != target.size
        || source.alignment != target.alignment || source.unsupported_spelling
        || target.unsupported_spelling return type_lookup_malformed();
    return current_bindings_resolve_declaration(bindings, owner);
}

resolve_c_cast_target :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    source_name: string,
    lookup_scope: string = "",
    admit_value: bool = true,
    require_owner := false,
) -> Type_Lookup_Result {
    pointer_designator, is_pointer := c_parse_pointer_designator(generation, source_name);
    defer array_free(pointer_designator.levels);
    if is_pointer {
        base := resolve_c_cast_target(
            generation, bindings, pointer_designator.base_name, lookup_scope, false, require_owner,
        );
        if base.status != .FOUND return base;
        if !base.type || !base.rendered_name {
            base.status = .MALFORMED;
            if !base.cause
                base.cause = "the pointer's base type has no exact Jai representation";
            return base;
        }
        pointee := base.type;
        if pointer_designator.base_qualifiers.is_const {
            qualified := c_new_private_ctype(generation);
            if !qualified {
                return type_lookup_allocation_failed(
                    "could not retain a C cast target qualifier.",
                );
            }
            qualified.* = pointee.*;
            qualified.is_const = true;
            pointee = qualified;
        }
        pointer_type := pointee;
        for pointer_designator.levels {
            pointer_type = c_new_private_pointer_type(generation, pointer_type, it);
            if !pointer_type {
                return type_lookup_allocation_failed(
                    "could not construct a C pointer cast target.",
                );
            }
        }
        rendered_name := copy_operation_string(generation, get_type_name(pointer_type));
        if !generation.success {
            return type_lookup_allocation_failed(
                "could not render a C pointer cast target.",
            );
        }
        selected: Type_Lookup_Result;
        selected.status = .FOUND;
        selected.declaration = base.declaration;
        selected.type = pointer_type;
        selected.source_owner = base.source_owner;
        if pointer_designator.levels.count == 1
            selected.source_pointee_type = base.source_type;
        selected.rendered_name = rendered_name;
        return finish_c_cast_target(generation, bindings, selected, admit_value);
    }

    keyword := c_keyword_type(generation, source_name);
    if keyword.status == .FOUND {
        if !keyword.type || !keyword.rendered_name {
            keyword.status = .MALFORMED;
            if !keyword.cause
                keyword.cause = format_operation_string(
                    generation, "C keyword type % has no Jai representation", source_name,
                );
            return keyword;
        }
        return finish_c_cast_target(
            generation, bindings, keyword, admit_value,
        );
    }

    lookup_name := source_name;
    tag_prefix: s64;
    if begins_with(lookup_name, "enum ") || begins_with(lookup_name, "class ") tag_prefix = 5;
    else if begins_with(lookup_name, "struct ") || begins_with(lookup_name, "union ") tag_prefix = 7;
    if tag_prefix > 0 lookup_name = slice(lookup_name, tag_prefix, lookup_name.count - tag_prefix);
    source := ifx tag_prefix > 0
        then source_type_lookup_tag(generation, *generation.parse.source_types, lookup_name, lookup_scope)
        else source_type_lookup(generation, *generation.parse.source_types, lookup_name, lookup_scope);
    if source.status == .AMBIGUOUS return type_lookup_ambiguous();
    if source.status != .FOUND || !source.source_owner {
        current := type_lookup_absent();
        if lookup_scope && !contains(lookup_name, "::") {
            scope := lookup_scope;
            while scope && current.status == .ABSENT {
                qualified := format_operation_string(generation, "%::%", scope, lookup_name);
                if !generation.success
                    return type_lookup_allocation_failed("could not qualify a scoped cast type.");
                current = current_bindings_resolve_type(bindings, qualified);
                separator := -1;
                if scope.count >= 2 for i: 0..scope.count - 2
                    if scope[i] == #char ":" && scope[i + 1] == #char ":" separator = i;
                if separator < 0 break;
                scope = slice(scope, 0, separator);
            }
        }
        if current.status == .ABSENT current = current_bindings_resolve_type(bindings, lookup_name);
        if current.status != .FOUND return current;
        if !current.declaration || !current.type {
            current.status = .MALFORMED;
            current.cause = "the current type owner has no CType";
            return current;
        }
        current.rendered_name = current.declaration.output_name;
        return finish_c_cast_target(generation, bindings, current, admit_value);
    }

    source_declaration := find_by_usr(generation, source.source_owner.usr);
    if source_declaration {
        current := current_cast_owner(generation, bindings, source.source_owner, source_declaration);
        if current.status == .FOUND {
            current.source_owner = source.source_owner;
            current.source_type = source_type_witness_for_declaration(
                generation, current.declaration,
            );
            current.rendered_name = current.declaration.output_name;
            return finish_c_cast_target(generation, bindings, current, admit_value);
        }
        if current.status != .ABSENT {
            current.source_owner = source.source_owner;
            return current;
        }
    }
    required_owner := require_owner || is_user_cursor(generation, source.source_owner.cursor)
        || array_find(generation.generator.options.system_types_to_include, lookup_name);
    if required_owner {
        result := type_lookup_absent();
        result.source_owner = source.source_owner;
        return result;
    }

    source_type: CXType;
    if source.source_owner.kind == .EnumDecl source_type = clang_getEnumDeclIntegerType(source.source_owner.cursor);
    else if source.source_owner.kind == .TypedefDecl || source.source_owner.kind == .TypeAliasDecl
        source_type = clang_getTypedefDeclUnderlyingType(source.source_owner.cursor);
    else if source.source_owner.kind == .StructDecl || source.source_owner.kind == .UnionDecl
        || source.source_owner.kind == .ClassDecl return type_lookup_absent();
    else return type_lookup_malformed();
    canonical := clang_getCanonicalType(source_type);
    if canonical.kind == .Float
        return finish_c_cast_target(generation, bindings, c_keyword_type(generation, "float"), admit_value);
    if canonical.kind == .Double
        return finish_c_cast_target(generation, bindings, c_keyword_type(generation, "double"), admit_value);
    if canonical.kind == .LongDouble {
        result := type_lookup_malformed();
        result.cause = "long double has no Jai type representation";
        return result;
    }
    numeric, ok := c_integer_type_from_cx(generation, canonical);
    if !generation.success return type_lookup_allocation_failed("C cast target conversion failed.");
    if !ok return type_lookup_malformed();
    name := c_integer_type_name(numeric);
    selected_type := c_graph_type_for_integer(generation, numeric);
    if !name || !selected_type {
        result := type_lookup_malformed();
        result.cause = "the selected C integer type has no Jai representation";
        return result;
    }
    selected := type_lookup_c_type(name, selected_type);
    selected.source_owner = source.source_owner;
    selected.source_type = source_type;
    return finish_c_cast_target(generation, bindings, selected, admit_value);
}

current_bindings_resolve_declaration :: (batch: *Current_Bindings, initial: *Declaration) -> Type_Lookup_Result {
    declaration := initial;
    seen: Address_Map;
    seen.allocator = batch.allocator;
    defer dispose_address_map(*seen);
    while declaration {
        membership := current_bindings_lookup_owner(batch, declaration);
        if membership.status != .FOUND return membership;
        if map_contains(*seen, declaration) return type_lookup_malformed();
        if !map_set(*seen, declaration, declaration) {
            return type_lookup_allocation_failed("could not track canonical type aliases.");
        }
        if declaration.kind == .TYPEDEF || declaration.kind == .STRUCT || declaration.kind == .ENUM {
            if comment_only_typedef(batch, declaration) {
                return .{status = .BLOCKED, cause = "the va_list typedef is emitted only as a comment"};
            }
            return current_type_owner_is_available(batch, declaration);
        }
        if declaration.kind != .MACRO_DEFINITION return type_lookup_malformed();

        expression := declaration.expression;
        parentheses: Address_Map;
        parentheses.allocator = batch.allocator;
        defer dispose_address_map(*parentheses);
        while expression && expression.kind == .PARENTHESES {
            if map_contains(*parentheses, expression) return type_lookup_malformed();
            if !map_set(*parentheses, expression, expression) {
                return type_lookup_allocation_failed("could not track type-alias syntax.");
            }
            expression = (cast(*Parentheses) expression).inner;
        }
        if !expression || expression.kind != .IDENTIFIER return type_lookup_malformed();
        identifier := cast(*Identifier) expression;
        selected := current_bindings_select_identifier(batch, identifier);
        if selected.status != .FOUND return selected;
        declaration = selected.declaration;
    }
    return type_lookup_absent();
}

// Only plain aliases inherit a va_list typedef's missing Jai name, not
// pointers or visitor-provided external definitions. Memoize on this binding
// view, not on the C graph (which still diagnoses required by-value uses).
comment_only_typedef :: (batch: *Current_Bindings, owner: *Declaration) -> bool {
    if !batch || !batch.generator || !owner || owner.kind != .TYPEDEF return false;
    if batch.globals return comment_only_typedef(batch.globals, owner);
    pending: [..] *Current_Binding_Row;
    pending.allocator = batch.allocator;
    defer array_free(pending);
    current := owner;
    inert := false;
    while current && current.type && !current.private_jai_type_alias {
        if current.type == batch.generator.type_def_va_list { inert = true; break; }
        if !current.type.type_of_typedef break;
        row := cast(*Current_Binding_Row) map_find(*batch.by_declaration, current);
        if !row || row.blocked break;
        // Cycles stay on the ordinary malformed-type diagnostic path.
        if row.typedef_form != .UNKNOWN {
            inert = row.typedef_form == .COMMENT_ONLY;
            break;
        }
        row.typedef_form = .CHECKING;
        array_add(*pending, row);
        current = cast(*Declaration) current.type.type_of_typedef;
    }
    for pending it.typedef_form = ifx inert then .COMMENT_ONLY else .NORMAL;
    return inert;
}

current_bindings_check_ancestors :: (batch: *Current_Bindings, declaration: *Declaration) -> Type_Lookup_Result {
    seen: Address_Map;
    seen.allocator = batch.allocator;
    defer dispose_address_map(*seen);
    current := declaration;
    while current {
        if current.decl_flags & .OMIT_FROM_OUTPUT return type_lookup_blocked();
        if map_contains(*seen, current) return type_lookup_malformed();
        if !map_set(*seen, current, current) {
            return type_lookup_allocation_failed("could not track emitted type ownership.");
        }
        current = current.parent;
    }
    return type_lookup_found(declaration);
}

// Only the source can authorize substitution. A visitor-synthesized alias
// or a pointer-shaped graph is not evidence of a fixed C prototype.
capture_omitted_typedef :: (generation: *Generator_State, info: *Declaration_Info) {
    if info.typedef_callback != .Invalid
        info.external_callback = c_call_convention_matches(generation, info.typedef_callback);
    if info.typedef_integer {
        expected := canonical_number_type(generation.generator, info.typedef_integer);
        if expected && expected.alignment == info.source_alignment info.external_integer = expected;
    }
}

external_type_owner :: (generation: *Generator_State, owner: *Declaration) -> *Declaration_Info {
    if !generation || !owner || owner.parent || !owner.output_name || !(owner.decl_flags & .OMIT_FROM_OUTPUT) return null;
    info := info_of(generation, owner);
    if !info || owner.type != info.source_type_graph return null;
    if owner.kind == .TYPEDEF && (info.external_integer || (info.external_callback && !(cast(*Typedef) owner).flags))
        return info;
    if owner.kind == .STRUCT && info.cpp_value_record == .EXTERNAL
        && owner.name == owner.output_name && !(cast(*Struct) owner).template_type_params.count
        return info;
    return null;
}

// A direct CType edge can refer to a type supplied by the importing module.
// Keep ordinary name lookup (including macro/cast resolution) blocked. Missing
// declarations and children of omitted scopes have no such external owner.
current_c_type_reference :: (
    generation: *Generator_State, batch: *Current_Bindings, owner: *Declaration,
) -> Type_Lookup_Result {
    membership := current_bindings_lookup_owner(batch, owner);
    if membership.status == .BLOCKED && external_type_owner(generation, owner) return type_lookup_found(owner);
    return membership;
}

current_type_owner_is_available :: (
    batch: *Current_Bindings, owner: *Declaration, direct_reference: *Generator_State = null,
) -> Type_Lookup_Result {
    if !owner.output_name return type_lookup_blocked();
    if owner.kind == .STRUCT return type_lookup_found(owner);
    if owner.kind == .ENUM {
        enum_owner := cast(*Enum) owner;
        if enum_owner.flags & .IS_ANONYMOUS || owner.decl_flags & .IS_ANONYMOUS return type_lookup_malformed();
        return type_lookup_found(owner);
    }
    if owner.kind != .TYPEDEF || !owner.type return type_lookup_malformed();

    type := owner.type;
    seen: Address_Map;
    seen.allocator = batch.allocator;
    defer dispose_address_map(*seen);
    while type {
        if map_contains(*seen, type) return type_lookup_malformed();
        if !map_set(*seen, type, type) {
            return type_lookup_allocation_failed("could not track canonical CType aliases.");
        }
        // Name availability belongs to the owner. The requested-use
        // classifier decides whether this marked form can be emitted.
        if type.unsupported_spelling return type_lookup_found(owner);
        if batch.generator && (type == batch.generator.type_def_bool || type == batch.generator.type_def_void) {
            return type_lookup_found(owner);
        }
        if type.type_of_typedef {
            nested := cast(*Declaration) type.type_of_typedef;
            membership := current_c_type_reference(direct_reference, batch, nested);
            if membership.status != .FOUND return membership;
            type = nested.type;
        } else if type.pointer_to {
            type = type.pointer_to;
        } else if type.type_of_struct {
            record := cast(*Declaration) type.type_of_struct;
            if record.decl_flags & .OMIT_FROM_OUTPUT return type_lookup_blocked();
            if owner.type == type && struct_type_prints_inline(cast(*Struct) record) {
                ancestry := current_bindings_check_ancestors(batch, record);
                if ancestry.status == .FOUND return type_lookup_found(owner);
                return ancestry;
            }
            dependency := current_bindings_lookup_owner(batch, record);
            if dependency.status != .FOUND return dependency;
            return type_lookup_found(owner);
        } else if type.type_of_enum {
            enum_owner := cast(*Declaration) type.type_of_enum;
            if enum_owner.decl_flags & .OMIT_FROM_OUTPUT return type_lookup_blocked();
            dependency := current_bindings_lookup_owner(batch, enum_owner);
            if dependency.status != .FOUND return dependency;
            return type_lookup_found(owner);
        } else if type.array_element_type {
            type = type.array_element_type;
        } else if type.type_of_function || type.number_flags {
            return type_lookup_found(owner);
        } else {
            return type_lookup_malformed();
        }
    }
    return type_lookup_malformed();
}

c_type_use_name :: (use: C_Type_Use) -> string {
    if use == .TYPE_DECLARATION return "type declaration";
    if use == .OBJECT_STORAGE return "object storage";
    if use == .OBJECT_POINTEE return "object pointee";
    if use == .C_PARAMETER return "C parameter";
    if use == .C_RESULT return "C result";
    if use == .CALLABLE return "callable";
    if use == .JAI_WRAPPER_VALUE return "Jai wrapper value";
    return "value expression";
}

c_type_reason_name :: (reason: C_Type_Reason) -> string {
    if reason == .UNSUPPORTED_FORM return "the source type has no exact Jai form";
    if reason == .UNSPELLABLE_SOURCE_TYPE return "the source type has no Jai type spelling";
    if reason == .MISSING_LAYOUT return "complete C storage layout is unavailable";
    if reason == .INVALID_LAYOUT return "C storage layout cannot be reproduced exactly";
    if reason == .INVALID_SHAPE return "the converted type graph is incomplete";
    if reason == .UNSUPPORTED_VALUE return "the value representation is not exact";
    if reason == .CPP_EMPTY_VALUE return "an empty C++ object has storage but no proven by-value calling convention";
    if reason == .UNSUPPORTED_CALLABLE return "the callable form is unsupported";
    if reason == .CYCLE return "the required C type graph is cyclic";
    if reason == .MISSING_OWNER return "the required named type owner is not emitted";
    if reason == .ALLOCATION_FAILURE return "C type classification could not complete";
    return "no failure";
}

c_type_is_storage_use :: (use: C_Type_Use) -> bool {
    return use == .TYPE_DECLARATION || use == .OBJECT_STORAGE;
}

c_type_result :: (representation: C_Type_Representation) -> C_Type_Result {
    return .{representation = representation};
}

c_type_failure_path :: (walk: *C_Type_Walk) -> string {
    builder: String_Builder;
    builder.allocator = temp;
    defer free_buffers(*builder);
    if walk.root {
        append(*builder, walk.root.name);
        append(*builder, ": ");
    }
    for walk.stack {
        if it_index append(*builder, " -> ");
        append(*builder, it.label);
        if it.declaration {
            if it.label append(*builder, " ");
            append(*builder, it.declaration.name);
        }
        if it.type && it.type.kind == .UNSUPPORTED
            && it.type.data.unsupported.spelling
        {
            print_to_builder(
                *builder, " (% type)", it.type.data.unsupported.spelling,
            );
        }
    }
    if walk.failure_declaration
        print_to_builder(*builder, " -> member %", walk.failure_declaration.name);
    return finish_builder_with_allocator(*builder, temp);
}

c_type_unspellable_source_for_walk :: (
    walk: *C_Type_Walk,
) -> CXType, bool {
    declaration := walk.failure_declaration;
    label: string;
    if walk.stack.count {
        item := walk.stack[walk.stack.count - 1];
        if !declaration declaration = item.declaration;
        label = item.label;
    }
    info := info_of(walk.generation, declaration);
    if !info || !info.has_source_type return .{}, false;
    return cx_type_unspellable_source_leaf(walk.generation, info.source_type, label);
}

c_type_failure :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
    reason: C_Type_Reason,
    path: string = "",
) -> C_Type_Result {
    result: C_Type_Result;
    result.representation = .UNSUPPORTED_REQUIRED;
    result.cause_type = ifx type then type.source_identity else null;
    result.reason = reason;
    result.path = ifx path then path else c_type_failure_path(walk);
    result.failure_declaration = walk.failure_declaration;
    if !result.failure_declaration && walk.stack.count
        result.failure_declaration = walk.stack[walk.stack.count - 1].declaration;
    if result.reason == .UNSUPPORTED_FORM || result.reason == .UNSPELLABLE_SOURCE_TYPE
        || result.reason == .UNSUPPORTED_VALUE || result.reason == .INVALID_LAYOUT
        || result.reason == .MISSING_LAYOUT
    {
        source_type, found := c_type_unspellable_source_for_walk(walk);
        if found {
            result.reason = .UNSPELLABLE_SOURCE_TYPE;
            result.source_type = source_type;
        }
    }
    return result;
}

c_type_owner_status :: (
    walk: *C_Type_Walk,
    owner: *Declaration,
) -> Type_Lookup_Result {
    if !owner return type_lookup_malformed();
    if !walk.bindings {
        if !owner.output_name || owner.decl_flags & .OMIT_FROM_OUTPUT
            return type_lookup_blocked();
        return type_lookup_found(owner);
    }
    membership := current_c_type_reference(walk.generation, walk.bindings, owner);
    if membership.status != .FOUND return membership;
    if owner.kind == .STRUCT && struct_type_prints_inline(cast(*Struct) owner)
        return type_lookup_found(owner);
    return current_type_owner_is_available(walk.bindings, owner, direct_reference = walk.generation);
}

c_type_pointer_layout_matches_target :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
) -> bool {
    if !walk.generation.success || !type || type.kind != .POINTER return false;
    _, _, valid := emitted_type_geometry(type);
    return valid && c_target_pointer_geometry_matches(
        walk.generation, type.size, type.alignment,
    );
}

c_type_scalar_form_is_exact :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
) -> bool {
    if !type return false;
    size, alignment, valid := emitted_type_geometry(type);
    if !valid return false;
    if type.kind == .BOOLEAN {
        canonical := walk.generator.type_def_bool;
        return canonical && size == canonical.size && alignment == canonical.alignment;
    }
    if type.kind == .NUMBER {
        canonical := canonical_number_type(walk.generator, type.data.number_flags);
        return canonical && size == canonical.size && alignment == canonical.alignment;
    }
    return false;
}

c_type_storage_fallback :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
    use: C_Type_Use,
    reason: C_Type_Reason,
) -> C_Type_Result {
    if use == .OBJECT_POINTEE return c_type_result(.OPAQUE_POINTEE);
    if use == .TYPE_DECLARATION
        && reason == .UNSPELLABLE_SOURCE_TYPE
    {
        return c_type_failure(walk, type, reason);
    }
    if c_type_is_storage_use(use)
        && emitted_layout_has_valid_extents(type.size, type.alignment, true)
    {
        result := c_type_failure(walk, type, reason);
        result.representation = .LAYOUT_STORAGE;
        return result;
    }
    return c_type_failure(walk, type, reason);
}

c_type_lookup_failure :: (
    walk: *C_Type_Walk,
    owner: *Declaration,
    use: C_Type_Use,
    status: Type_Lookup_Result,
) -> C_Type_Result {
    if status.status == .ABSENT || status.status == .BLOCKED {
        if use == .OBJECT_POINTEE return c_type_result(.OPAQUE_POINTEE);
        return c_type_failure(walk, null, .MISSING_OWNER);
    }
    if status.status == .ALLOCATION_FAILED {
        if walk.generation.success
            report_error(walk.generation, "%", status.cause);
        return c_type_failure(walk, null, .ALLOCATION_FAILURE);
    }
    if status.status == .AMBIGUOUS
        return c_type_failure(walk, null, .MISSING_OWNER);
    return c_type_failure(walk, null, .INVALID_SHAPE);
}

classify_emitted_c_function :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
    declaration: *Declaration = null,
) -> C_Type_Result {
    if !type || type.kind != .FUNCTION
        return c_type_failure(walk, type, .UNSUPPORTED_CALLABLE);
    function := type.data.function;
    if function.return_type {
        result := classify_emitted_c_type(
            walk, function.return_type, .C_RESULT, "result", declaration,
        );
        if result.representation != .VALUE_ABI return result;
    }
    for function.arguments {
        label := ifx it.name then it.name else "parameter";
        argument := classify_emitted_c_type(
            walk, it.type, .C_PARAMETER, label, it.source,
        );
        if argument.representation != .VALUE_ABI return argument;
    }
    // Callable ingress admits the source convention for this target. Aggregate
    // carrier assignment belongs to the compiler's target ABI owner.
    return c_type_result(.VALUE_ABI);
}

classify_emitted_hidden_storage :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
) -> C_Type_Result {
    if !type return c_type_failure(walk, type, .INVALID_SHAPE);
    if type.kind == .UNSUPPORTED
        return c_type_storage_fallback(walk, type, .OBJECT_STORAGE, .UNSUPPORTED_FORM);
    if type.kind == .VOID || type.kind == .FUNCTION
        return c_type_failure(walk, type, .INVALID_LAYOUT);
    if type.kind == .BOOLEAN || type.kind == .NUMBER {
        if c_type_scalar_form_is_exact(walk, type) return c_type_result(.VALUE_ABI);
        return c_type_result(.LAYOUT_STORAGE);
    }
    if type.kind == .POINTER {
        if c_type_pointer_layout_matches_target(walk, type)
            return c_type_result(.VALUE_ABI);
        return c_type_result(.LAYOUT_STORAGE);
    }
    if type.kind == .ARRAY {
        array := type.data.array;
        _, _, valid := emitted_type_geometry(type);
        if !valid || array.count <= 0 return c_type_result(.LAYOUT_STORAGE);
        element := classify_emitted_hidden_storage(walk, array.element);
        if element.representation != .VALUE_ABI return c_type_result(.LAYOUT_STORAGE);
        return c_type_result(.VALUE_ABI);
    }
    if type.kind == .NOMINAL {
        nominal := type.data.nominal;
        if nominal.kind == .TYPEDEF || nominal.kind == .ENUM {
            inner := classify_emitted_hidden_storage(walk, nominal.underlying);
            if inner.representation != .VALUE_ABI return c_type_result(.LAYOUT_STORAGE);
            _, _, valid := emitted_type_geometry(type);
            return ifx valid then c_type_result(.VALUE_ABI) else c_type_result(.LAYOUT_STORAGE);
        }
        if nominal.kind == .STRUCT {
            plan := nominal.record;
            if !plan || !plan.layout_valid || type.size != plan.size
                || type.alignment != plan.alignment
                || plan.representation != .VALUE_ABI
            {
                return c_type_result(.LAYOUT_STORAGE);
            }
            for plan.rows {
                if it.role != .VALUE continue;
                inner := classify_emitted_hidden_storage(walk, it.type);
                if inner.representation != .VALUE_ABI {
                    if !walk.failure_declaration
                        walk.failure_declaration = it.source;
                    return c_type_result(.LAYOUT_STORAGE);
                }
            }
            return c_type_result(.VALUE_ABI);
        }
    }
    return c_type_result(.LAYOUT_STORAGE);
}

classify_emitted_c_record_contents :: (
    walk: *C_Type_Walk,
    plan: *Prepared_C_Record,
) -> C_Type_Result {
    representation := plan.representation;
    for plan.rows {
        row := it;
        if row.role != .VALUE continue;
        result := ifx row.is_private
            then classify_emitted_hidden_storage(walk, row.type)
            else classify_emitted_c_type(
                walk, row.type, .OBJECT_STORAGE, "member", row.source,
        );
        if result.representation == .TYPED_STORAGE {
            representation = .TYPED_STORAGE;
        } else if result.representation != .VALUE_ABI {
            if !walk.failure_declaration walk.failure_declaration = row.source;
            return result;
        }
    }
    for plan.bitfields {
        access := it;
        result := ifx access.is_private
            then classify_emitted_hidden_storage(walk, access.type)
            else classify_emitted_c_type(
                walk, access.type, .OBJECT_STORAGE, "bitfield", access.source,
        );
        if result.representation != .VALUE_ABI {
            if !walk.failure_declaration walk.failure_declaration = access.source;
            return result;
        }
    }
    return c_type_result(representation);
}

classify_emitted_c_record :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
    use: C_Type_Use,
) -> C_Type_Result {
    nominal := type.data.nominal;
    if !nominal.declaration || nominal.declaration.kind != .STRUCT
        || nominal.kind != .STRUCT
    {
        return c_type_failure(walk, type, .INVALID_SHAPE);
    }
    record := cast(*Struct) nominal.declaration;
    owner := c_type_owner_status(walk, nominal.declaration);
    if owner.status != .FOUND {
        if use == .OBJECT_POINTEE
            && (owner.status == .ABSENT || owner.status == .BLOCKED)
        {
            return c_type_result(.OPAQUE_POINTEE);
        }
        return c_type_lookup_failure(walk, nominal.declaration, use, owner);
    }
    if record.decl_flags & .IS_FORWARD_DECLARATION {
        if use == .TYPE_DECLARATION || use == .OBJECT_POINTEE
            return c_type_result(.VALUE_ABI);
        return c_type_failure(walk, type, .MISSING_LAYOUT);
    }

    if use == .OBJECT_POINTEE {
        plan := nominal.record;
        if !plan {
            found := map_find(*walk.records.by_record, cast(*void) record);
            if found plan = cast(*Prepared_C_Record) found;
        }
        if !plan {
            plan = prepare_c_record(walk.records, record);
            if !plan {
                if !walk.generation.success
                    return c_type_failure(walk, type, .ALLOCATION_FAILURE);
                return c_type_result(.OPAQUE_POINTEE);
            }
        }
        if !plan.layout_valid
            return c_type_result(.OPAQUE_POINTEE);
        if plan.representation == .LAYOUT_STORAGE && plan.failure_member {
            failure_info := info_of(walk.generation, plan.failure_member);
            if failure_info && failure_info.has_source_type {
                _, unspellable := cx_type_unspellable_source_leaf(
                    walk.generation, failure_info.source_type, "",
                );
                if unspellable return c_type_result(.OPAQUE_POINTEE);
            }
        }
        return c_type_result(.VALUE_ABI);
    }

    plan := nominal.record;
    if !plan {
        found := map_find(*walk.records.by_record, cast(*void) record);
        if found plan = cast(*Prepared_C_Record) found;
    }
    if !plan {
        plan = prepare_c_record(walk.records, record);
        if !plan {
            reason: C_Type_Reason = ifx walk.generation.success
                then .INVALID_LAYOUT else .ALLOCATION_FAILURE;
            return c_type_failure(
                walk, type, reason,
            );
        }
    }
    if plan.preparing {
        return c_type_failure(walk, type, .CYCLE);
    }
    if !plan.layout_valid || type.size != plan.size || type.alignment != plan.alignment {
        walk.failure_declaration = plan.failure_member;
        return c_type_failure(walk, type, .INVALID_LAYOUT);
    }
    if plan.representation == .LAYOUT_STORAGE {
        walk.failure_declaration = plan.failure_member;
        if c_type_is_storage_use(use)
            return c_type_result(.LAYOUT_STORAGE);
        if use != .OBJECT_POINTEE {
            _, has_unspellable_family := c_type_unspellable_source_for_walk(walk);
            if has_unspellable_family
                return c_type_failure(walk, type, .UNSPELLABLE_SOURCE_TYPE);
        }
        return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
    }
    contents := classify_emitted_c_record_contents(walk, plan);
    if contents.representation == .UNSUPPORTED_REQUIRED {
        if contents.reason == .UNSPELLABLE_SOURCE_TYPE return contents;
        if c_type_is_storage_use(use) return c_type_result(.LAYOUT_STORAGE);
        return contents;
    }
    if contents.representation == .LAYOUT_STORAGE {
        if c_type_is_storage_use(use) return c_type_result(.LAYOUT_STORAGE);
        return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
    }
    if contents.representation == .TYPED_STORAGE {
        if c_type_is_storage_use(use) return contents;
        return c_type_failure(walk, type, .CPP_EMPTY_VALUE);
    }
    if use == .TYPE_DECLARATION || use == .OBJECT_STORAGE
        || use == .C_PARAMETER || use == .C_RESULT
        || use == .JAI_WRAPPER_VALUE || use == .VALUE_EXPRESSION
    {
        return c_type_result(.VALUE_ABI);
    }
    return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
}

classify_emitted_c_type :: (
    walk: *C_Type_Walk,
    type: *Emitted_C_Type,
    use: C_Type_Use,
    label: string,
    declaration: *Declaration = null,
) -> C_Type_Result {
    if !type return c_type_failure(walk, type, .INVALID_SHAPE);
    for walk.stack {
        if it.type == type && it.use == use
            return c_type_failure(walk, type, .CYCLE);
    }
    item: C_Type_Walk_Item;
    item.type = type;
    item.use = use;
    item.label = label;
    item.declaration = declaration;
    array_add(*walk.stack, item);
    defer walk.stack.count -= 1;

    if type.kind == .JAI_STRING {
        if use == .JAI_WRAPPER_VALUE && walk.stack.count == 1
            return c_type_result(.VALUE_ABI);
        return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
    }
    if type.kind == .UNSUPPORTED {
        if use == .OBJECT_POINTEE && !type.data.unsupported.is_function
            return c_type_result(.OPAQUE_POINTEE);
        _, has_unspellable_family := c_type_unspellable_source_for_walk(walk);
        if has_unspellable_family
            return c_type_failure(walk, type, .UNSPELLABLE_SOURCE_TYPE);
        reason: C_Type_Reason = ifx type.data.unsupported.is_function
            || type.data.unsupported.is_function_pointer
            then .UNSUPPORTED_CALLABLE
            else .UNSUPPORTED_FORM;
        return c_type_storage_fallback(walk, type, use, reason);
    }
    if type.kind == .VOID {
        if type.size == 0
            && (use == .C_RESULT || use == .TYPE_DECLARATION || use == .OBJECT_POINTEE)
        {
            return c_type_result(.VALUE_ABI);
        }
        return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
    }
    if type.kind == .BOOLEAN {
        canonical := walk.generator.type_def_bool;
        exact := canonical && type.size == canonical.size
            && type.alignment == canonical.alignment;
        if exact return c_type_result(.VALUE_ABI);
        return c_type_storage_fallback(walk, type, use, .INVALID_LAYOUT);
    }
    if type.kind == .NUMBER {
        size, alignment, valid := emitted_type_geometry(type);
        canonical := canonical_number_type(walk.generator, type.data.number_flags);
        exact := valid && canonical && canonical.size == size && canonical.alignment == alignment;
        if exact return c_type_result(.VALUE_ABI);
        if use == .TYPE_DECLARATION
            return c_type_failure(walk, type, .INVALID_LAYOUT);
        return c_type_storage_fallback(walk, type, use, .INVALID_LAYOUT);
    }
    if type.kind == .POINTER {
        if !c_type_pointer_layout_matches_target(walk, type)
            return c_type_storage_fallback(walk, type, use, .INVALID_LAYOUT);
        pointee := type.data.pointer_to;
        if use == .CALLABLE {
            return classify_emitted_c_type(
                walk, pointee, .CALLABLE, "pointee", declaration,
            );
        }
        if emitted_c_type_is_callable(pointee) {
            callable := classify_emitted_c_type(
                walk, pointee, .CALLABLE, "pointee", declaration,
            );
            if callable.representation != .VALUE_ABI {
                if use == .OBJECT_POINTEE
                    return c_type_result(.OPAQUE_POINTEE);
                if c_type_is_storage_use(use)
                    return c_type_result(.LAYOUT_STORAGE);
                return callable;
            }
        } else {
            pointee_result := classify_emitted_c_type(
                walk, pointee, .OBJECT_POINTEE, "pointee", declaration,
            );
            if pointee_result.representation == .UNSUPPORTED_REQUIRED
                && !c_type_is_storage_use(use)
            {
                return pointee_result;
            }
        }
        return c_type_result(.VALUE_ABI);
    }
    if type.kind == .ARRAY {
        array := type.data.array;
        _, _, array_geometry_valid := emitted_type_geometry(type);
        // T[] has a name and can be pointed to, but has no storage extent.
        // C array parameters have already decayed to element pointers.
        if !array_geometry_valid || (array.count == 0 && use != .TYPE_DECLARATION && use != .OBJECT_POINTEE) {
            if use == .OBJECT_POINTEE return c_type_result(.OPAQUE_POINTEE);
            return c_type_failure(walk, type, .MISSING_LAYOUT);
        }
        if use != .TYPE_DECLARATION && use != .OBJECT_STORAGE
            && use != .OBJECT_POINTEE
        {
            return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
        }
        element := classify_emitted_c_type(
            walk, array.element, .OBJECT_STORAGE, "array element", declaration,
        );
        if element.reason == .UNSPELLABLE_SOURCE_TYPE {
            element.representation = .UNSUPPORTED_REQUIRED;
            return element;
        }
        return element;
    }
    if type.kind == .NOMINAL {
        nominal := type.data.nominal;
        if !nominal.declaration return c_type_failure(walk, type, .INVALID_SHAPE);
        if nominal.kind == .TYPEDEF {
            owner := c_type_owner_status(walk, nominal.declaration);
            if owner.status != .FOUND {
                if use == .OBJECT_POINTEE
                    && (owner.status == .ABSENT || owner.status == .BLOCKED)
                {
                    return c_type_result(.OPAQUE_POINTEE);
                }
                return c_type_lookup_failure(walk, nominal.declaration, use, owner);
            }
            target := classify_emitted_c_type(
                walk, nominal.underlying, use, "typedef",
                ifx declaration then declaration else nominal.declaration,
            );
            if target.representation == .UNSUPPORTED_REQUIRED {
                if use == .OBJECT_POINTEE return c_type_result(.OPAQUE_POINTEE);
                return target;
            }
            if use == .OBJECT_POINTEE || nominal.underlying.kind == .FUNCTION
                return target;
            _, _, typedef_geometry_valid := emitted_type_geometry(type);
            if !typedef_geometry_valid {
                if use == .TYPE_DECLARATION
                    return c_type_failure(walk, type, .INVALID_LAYOUT);
                return c_type_storage_fallback(walk, type, use, .INVALID_LAYOUT);
            }
            return target;
        }
        if nominal.kind == .STRUCT
            return classify_emitted_c_record(walk, type, use);
        if nominal.kind == .ENUM {
            enum_owner := cast(*Enum) nominal.declaration;
            if enum_owner.flags & .IS_ANONYMOUS || enum_owner.decl_flags & .IS_ANONYMOUS {
                backing := classify_emitted_c_type(
                    walk, nominal.underlying, use, "enum backing type",
                    ifx declaration then declaration else nominal.declaration,
                );
                if backing.representation == .UNSUPPORTED_REQUIRED
                    && use == .OBJECT_POINTEE
                {
                    return c_type_result(.OPAQUE_POINTEE);
                }
                return backing;
            }
            owner := c_type_owner_status(walk, nominal.declaration);
            if owner.status != .FOUND {
                if use == .OBJECT_POINTEE
                    && (owner.status == .ABSENT || owner.status == .BLOCKED)
                {
                    return c_type_result(.OPAQUE_POINTEE);
                }
                return c_type_lookup_failure(walk, nominal.declaration, use, owner);
            }
            _, _, enum_geometry_valid := emitted_type_geometry(type);
            if !enum_geometry_valid
                return c_type_storage_fallback(walk, type, use, .INVALID_LAYOUT);
            backing := classify_emitted_c_type(
                walk, nominal.underlying, use, "enum backing type",
                ifx declaration then declaration else nominal.declaration,
            );
            if backing.representation == .UNSUPPORTED_REQUIRED
                || backing.representation == .LAYOUT_STORAGE
            {
                if use == .OBJECT_POINTEE return c_type_result(.OPAQUE_POINTEE);
                if backing.representation == .LAYOUT_STORAGE
                    && c_type_is_storage_use(use)
                {
                    return backing;
                }
                return backing;
            }
            return c_type_result(.VALUE_ABI);
        }
        return c_type_failure(walk, type, .INVALID_SHAPE);
    }
    if type.kind == .FUNCTION {
        if use == .CALLABLE || use == .TYPE_DECLARATION
            return classify_emitted_c_function(walk, type, declaration);
        return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
    }
    return c_type_failure(walk, type, .UNSUPPORTED_VALUE);
}

classify_c_type :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    source: *CType,
    use: C_Type_Use,
    root: *Declaration = null,
) -> C_Type_Result {
    records: Prepared_C_Record_Builder;
    if !initialize_prepared_c_record_builder(*records, generation) {
        result: C_Type_Result;
        result.representation = .UNSUPPORTED_REQUIRED;
        result.reason = .ALLOCATION_FAILURE;
        return result;
    }
    defer dispose_prepared_c_record_builder(*records);
    return classify_c_type_with_records(
        generation, bindings, *records, source, use, root,
    );
}

classify_c_type_with_records :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    source: *CType,
    use: C_Type_Use,
    root: *Declaration = null,
) -> C_Type_Result {
    if !generation.success || !records {
        result: C_Type_Result;
        result.representation = .UNSUPPORTED_REQUIRED;
        result.cause_type = source;
        result.reason = .ALLOCATION_FAILURE;
        return result;
    }

    types: Emitted_C_Type_Builder;
    if !initialize_emitted_c_type_builder(*types, generation, *records.by_record) {
        result: C_Type_Result;
        result.representation = .UNSUPPORTED_REQUIRED;
        result.reason = .ALLOCATION_FAILURE;
        return result;
    }
    defer dispose_emitted_c_type_builder(*types);

    walk: C_Type_Walk;
    walk.generation = generation;
    walk.generator = generation.generator;
    walk.bindings = bindings;
    walk.records = records;
    walk.types = *types;
    walk.allocator = generation.allocator;
    walk.root = root;
    walk.stack.allocator = generation.allocator;
    defer array_free(walk.stack);

    if !source return c_type_failure(*walk, null, .INVALID_SHAPE);
    if use != .OBJECT_POINTEE
        && !prepare_c_value_type_dependencies(records, source)
    {
        reason: C_Type_Reason = ifx generation.success then .CYCLE else .ALLOCATION_FAILURE;
        return c_type_failure(
            *walk, null, reason,
        );
    }
    form := emitted_c_type_from_graph(*types, source);
    if !generation.success return c_type_failure(*walk, form, .ALLOCATION_FAILURE);
    if !form {
        failure := c_type_failure(*walk, null, .INVALID_SHAPE);
        failure.cause_type = source;
        return failure;
    }
    return classify_emitted_c_type(*walk, form, use, c_type_use_name(use), root);
}

classify_emitted_c_type_for_use :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    type: *Emitted_C_Type,
    use: C_Type_Use,
    root: *Declaration = null,
    allow_hidden := false,
) -> C_Type_Result {
    if !generation.success || !records {
        result: C_Type_Result;
        result.representation = .UNSUPPORTED_REQUIRED;
        result.cause_type = ifx type then type.source_identity else null;
        result.reason = .INVALID_SHAPE;
        return result;
    }
    walk: C_Type_Walk;
    walk.generation = generation;
    walk.generator = generation.generator;
    walk.bindings = bindings;
    walk.records = records;
    walk.allocator = generation.allocator;
    walk.root = root;
    walk.stack.allocator = generation.allocator;
    defer array_free(walk.stack);
    if allow_hidden return classify_emitted_hidden_storage(*walk, type);
    return classify_emitted_c_type(
        *walk, type, use, c_type_use_name(use), root,
    );
}

report_c_type_failure :: (
    generation: *Generator_State,
    use: C_Type_Use,
    declaration: *Declaration,
    result: C_Type_Result,
    request_name: string = "",
) -> bool {
    source_name: string;
    line: u32;
    column: u32;
    location_owner := ifx result.failure_declaration
        then result.failure_declaration
        else declaration;
    if location_owner && !location_owner.location.file && declaration
        location_owner = declaration;
    if location_owner {
        line = location_owner.location.line;
        column = location_owner.location.column;
        if location_owner.location.file
            source_name = file_name_of(generation, location_owner.location.file);
        if !generation.success return false;
    }
    spelling := ifx result.cause_type
        then result.cause_type.unsupported_spelling
        else "";
    if result.cause_type && result.cause_type == generation.generator.type_def_jai_string
        spelling = "string";
    if !spelling && location_owner && location_owner.kind == .TYPEDEF
        spelling = location_owner.name;
    if result.reason == .UNSPELLABLE_SOURCE_TYPE && result.source_type.kind != .Invalid {
        spelling = take_operation_string(
            generation, clang_getTypeSpelling(result.source_type),
        );
        if !generation.success return false;
    }
    if !spelling && location_owner {
        info := info_of(generation, location_owner);
        if info && info.has_source_type {
            spelling = take_operation_string(
                generation, clang_getTypeSpelling(info.source_type),
            );
            if !generation.success return false;
        }
    }
    request := ifx request_name then request_name
        else ifx declaration then declaration.name else "";
    if source_name {
        if request
            report_error(
                generation,
                "Bindings_Generator: C type % is not representable as % because % at %:%:% along % (requested by %).",
                spelling, c_type_use_name(use), c_type_reason_name(result.reason),
                source_name, line, column, result.path, request,
            );
        else
            report_error(
                generation,
                "Bindings_Generator: C type % is not representable as % because % at %:%:% along %.",
                spelling, c_type_use_name(use), c_type_reason_name(result.reason),
                source_name, line, column, result.path,
            );
    } else if location_owner {
        if request
            report_error(
                generation,
                "Bindings_Generator: C type % is not representable as % because % at line %:% along % (requested by %).",
                spelling, c_type_use_name(use), c_type_reason_name(result.reason),
                line, column, result.path, request,
            );
        else
            report_error(
                generation,
                "Bindings_Generator: C type % is not representable as % because % at line %:% along %.",
                spelling, c_type_use_name(use), c_type_reason_name(result.reason),
                line, column, result.path,
            );
    } else {
        if request
            report_error(
                generation,
                "Bindings_Generator: C type % is not representable as % because % along % (requested by %).",
                spelling, c_type_use_name(use), c_type_reason_name(result.reason),
                result.path, request,
            );
        else
            report_error(
                generation,
                "Bindings_Generator: C type % is not representable as % because % along %.",
                spelling, c_type_use_name(use), c_type_reason_name(result.reason), result.path,
            );
    }
    return false;
}

require_emitted_c_type :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    type: *Emitted_C_Type,
    use: C_Type_Use,
    declaration: *Declaration = null,
    allow_hidden := false,
    request_name: string = "",
) -> bool {
    if !generation.success return false;
    result := classify_emitted_c_type_for_use(
        generation, bindings, records, type, use, declaration, allow_hidden,
    );
    if !generation.success return false;
    if result.representation != .UNSUPPORTED_REQUIRED return true;
    return report_c_type_failure(
        generation, use, declaration, result, request_name,
    );
}

require_function_emission_types :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    function: *Function,
    use: Function_Emission_Use,
    arguments: [] Function_Emission_Argument,
    records: *Prepared_C_Record_Builder = null,
) -> bool {
    if !generation.success return false;
    if use.mode != .INNER_WRAPPER_CALL
        && function.type && function.type.unsupported_spelling
    {
        result := classify_c_type(
            generation, bindings, function.type, .CALLABLE,
            cast(*Declaration) function,
        );
        if !generation.success return false;
        if result.representation != .VALUE_ABI
            return report_c_type_failure(
                generation, .CALLABLE, cast(*Declaration) function, result,
                use.function_name,
            );
    }
    if use.mode == .INNER_WRAPPER_CALL return true;
    signature := use.function_type_form;
    if !signature || signature.kind != .FUNCTION
        || signature.data.function.arguments.count != arguments.count
    {
        report_error(generation, "Bindings_Generator: selected function use has an incomplete type product.");
        return false;
    }
    local_records: Prepared_C_Record_Builder;
    if !records {
        if !initialize_prepared_c_record_builder(*local_records, generation) {
            report_error(generation, "Bindings_Generator: could not initialize selected function type admission.");
            return false;
        }
        records = *local_records;
    }
    defer if records == *local_records dispose_prepared_c_record_builder(records);

    value_use := ifx use.mode == .FOREIGN_DECLARATION
        then C_Type_Use.C_PARAMETER else C_Type_Use.JAI_WRAPPER_VALUE;
    result_use := ifx use.mode == .FOREIGN_DECLARATION
        then C_Type_Use.C_RESULT else C_Type_Use.JAI_WRAPPER_VALUE;
    result_type := signature.data.function.return_type;
    has_result_value := result_type && result_type.kind != .VOID;
    if (use.mode == .FOREIGN_DECLARATION || has_result_value)
        && !require_emitted_c_type(
            generation, bindings, records,
            result_type, result_use, cast(*Declaration) function,
            request_name = use.function_name,
        ) {
        return false;
    }
    for argument, index: arguments {
        if !require_emitted_c_type(
            generation, bindings, records,
            signature.data.function.arguments[index].type, value_use,
            argument.declaration, request_name = use.function_name,
        ) {
            return false;
        }
    }
    return generation.success;
}

require_c_type :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    source: *CType,
    use: C_Type_Use,
    declaration: *Declaration = null,
) -> bool {
    if !generation.success return false;
    result := classify_c_type(generation, bindings, source, use, declaration);
    if !generation.success return false;
    if result.representation != .UNSUPPORTED_REQUIRED return true;
    return report_c_type_failure(generation, use, declaration, result);
}

require_c_type_with_records :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    source: *CType,
    use: C_Type_Use,
    declaration: *Declaration = null,
) -> bool {
    if !generation.success return false;
    result := classify_c_type_with_records(
        generation, bindings, records, source, use, declaration,
    );
    if !generation.success return false;
    if result.representation != .UNSUPPORTED_REQUIRED return true;
    return report_c_type_failure(generation, use, declaration, result);
}

macro_expression_dependency :: (bindings: *Current_Bindings, expression: *Expression) -> Type_Lookup_Result {
    if expression.kind == .IDENTIFIER {
        identifier := cast(*Identifier) expression;
        if identifier.declaration {
            exact := current_bindings_lookup_owner(bindings, identifier.declaration);
            if exact.status == .FOUND && identifier.declaration.kind == .MACRO_DEFINITION return exact;
        }
        named := current_bindings_lookup_qualified_name(bindings, identifier.name);
        if named.status == .FOUND && named.declaration.kind == .MACRO_DEFINITION return named;
        return type_lookup_absent();
    }
    if expression.kind == .TYPE_CAST {
        type_cast := cast(*Type_Cast) expression;
        named := current_bindings_lookup_name(bindings, type_cast.type_name);
        if named.status == .FOUND && named.declaration.kind == .MACRO_DEFINITION return named;
    }
    return type_lookup_absent();
}

Dependency_Node_Kind :: enum { DECLARATION; TYPE; EXPRESSION; }
Dependency_Node :: struct {
    kind: Dependency_Node_Kind;
    pointer: *void;
    source_context: C_Source_Context;
    required: bool;
    type_use: C_Type_Use;
}

// Keep the node itself as the visit key. Addresses are shared between
// uses (notably a pointer's target and a later by-value parameter).
Dependency_Visit :: struct {
    node: Dependency_Node;
    previous: *Dependency_Visit;
}

// The address map borrows stable entries for just this binding batch.
Dependency_Visit_Block :: struct {
    previous: *Dependency_Visit_Block;
    used: s64;
    entries: [64] Dependency_Visit;
}

dependency_node_use_matches :: (left: *Dependency_Node, right: *Dependency_Node) -> bool {
    if left.kind != right.kind || left.required != right.required
        || left.type_use != right.type_use
    {
        return false;
    }
    if left.kind != .EXPRESSION return true;
    a := left.source_context;
    b := right.source_context;
    return a.lookup_scope == b.lookup_scope
        && a.semantic_owner == b.semantic_owner
        && a.file_name == b.file_name
        && a.source_file == b.source_file
        && a.line == b.line && a.column == b.column && a.offset == b.offset
        && a.cxx == b.cxx && a.os == b.os && a.cpu == b.cpu
        && a.integer_profile == b.integer_profile
        && a.float_profile == b.float_profile
        && a.source_fp_flags == b.source_fp_flags
        && a.source_fp_policy_unknown == b.source_fp_policy_unknown
        && a.source_charset_unsupported == b.source_charset_unsupported
        && a.source_charset_unknown == b.source_charset_unknown
        && a.source_charset_utf8_override == b.source_charset_utf8_override;
}

Dependency_Stack :: struct {
    nodes: [..] Dependency_Node;
    inert_leaves: bool;
}

push_dependency_node :: (
    generation: *Generator_State,
    pending: *Dependency_Stack,
    kind: Dependency_Node_Kind,
    pointer: *void,
    source_context: C_Source_Context = .{},
    required := true,
    type_use: C_Type_Use = .OBJECT_STORAGE,
) -> bool {
    if !generation.success return false;
    if !pointer return true;
    if pending.inert_leaves {
        if kind == .DECLARATION {
            decl := cast(*Declaration) pointer;
            if decl.decl_flags & .OMIT_FROM_OUTPUT return true;
            // Signatures enter separately at selection. Even a function can
            // have an output expression via an edited enum parent.
            if !decl.expression {
                if decl.kind == .FUNCTION return true;
                if (decl.kind == .DECLARATION || decl.kind == .TYPEDEF)
                    && dependency_scalar_leaf(decl.type) return true;
            }
        } else if kind == .TYPE {
            if dependency_scalar_leaf(cast(*CType) pointer) return true;
        } else if kind == .EXPRESSION && (cast(*Expression) pointer).kind == .LITERAL return true;
    }
    array_add(*pending.nodes, .{kind, pointer, source_context, required, type_use});
    return true;
}

admit_source_type :: (generation: *Generator_State, source: *Source_Type_Row) {
    if !generation.success || !source return;
    existing := find_by_usr(generation, source.usr);
    if !generation.success return;
    if existing && map_contains(*generation.parse.placed, existing) return;
    owner: *Declaration;
    if source.kind == .EnumDecl owner = cast(*Declaration) get_enum(generation, source.cursor);
    else if source.kind == .StructDecl || source.kind == .ClassDecl || source.kind == .UnionDecl owner = cast(*Declaration) get_record(generation, source.cursor);
    else owner = cast(*Declaration) get_typedef(generation, source.cursor);
    if !generation.success return;
    if !owner owner = find_by_usr(generation, source.usr);
    if !generation.success || !owner return;
    // Admission history prevents a removed or omitted source owner returning.
    if map_contains(*generation.parse.placed, owner) return;
    place(generation, owner, null);
    if generation.success name_declaration(generation, owner, true);
}

admit_graph_type_dependencies :: (generation: *Generator_State, extra: [] *Declaration = .[]) -> bool {
    while generation.success {
        batch: Current_Bindings;
        built := current_global_bindings_build(generation, *batch);
        if !built.succeeded {
            current_bindings_dispose(*batch);
            report_error(generation, built.cause);
            return false;
        }
        demands: [..] *Source_Type_Row;
        demands.allocator = generation.allocator;
        if !collect_graph_type_dependencies(generation, *batch, extra, *demands) {
            array_free(demands);
            current_bindings_dispose(*batch);
            return false;
        }
        current_bindings_dispose(*batch);
        if !demands.count {
            array_free(demands);
            return generation.success;
        }
        for demands admit_source_type(generation, it);
        array_free(demands);
    }
    return false;
}

find_source_demand :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    name: string,
    demands: *[..] *Source_Type_Row,
    seen: *Address_Map,
    is_cast := false,
    source_scope: string = "",
    required := true,
) -> bool {
    source_owner: *Source_Type_Row;
    if is_cast {
        selected := resolve_c_cast_target(
            generation, bindings, name, source_scope, false, require_owner = required,
        );
        if selected.status == .ALLOCATION_FAILED {
            report_error(generation, selected.cause);
            return false;
        }
        if selected.status == .AMBIGUOUS {
            if !required return true;
            report_error(generation, "Bindings_Generator: C cast type % has multiple source owners.", name);
            return false;
        }
        if selected.status != .ABSENT return true;
        source_owner = selected.source_owner;
    } else {
        current := current_bindings_lookup_name(bindings, name);
        if current.status == .FOUND || current.status == .BLOCKED || current.status == .AMBIGUOUS return true;
        source := source_type_lookup(
            generation, *generation.parse.source_types, name, source_scope,
        );
        if source.status == .ABSENT return true;
        if source.status == .AMBIGUOUS {
            if !required return true;
            report_error(generation, "Bindings_Generator: C typename % has multiple source owners.", name);
            return false;
        }
        if source.status != .FOUND return true;
        source_owner = source.source_owner;
    }
    if !source_owner return true;
    existing := find_by_usr(generation, source_owner.usr);
    if !generation.success return false;
    if existing && map_contains(*generation.parse.placed, existing) return true;
    if !required return true;
    if map_contains(seen, source_owner) return true;
    if !map_set(seen, source_owner, source_owner) {
        report_error(generation, "Bindings_Generator: could not record a referenced source type.");
        return false;
    }
    array_add(demands, source_owner);
    return true;
}

dependency_type_contains_callable :: (
    generation: *Generator_State,
    source: *CType,
) -> bool {
    if !generation.success return false;
    // This is a chain, not a graph. A half-speed cursor detects malformed
    // pointer/alias cycles without allocating a set for every pointer.
    current := source;
    slow := source;
    advance_slow := false;
    while current {
        if current.type_of_function return true;
        current = ifx current.type_of_typedef then current.type_of_typedef.type else current.pointer_to;
        if advance_slow {
            slow = ifx slow.type_of_typedef then slow.type_of_typedef.type else slow.pointer_to;
        }
        if current == slow return false;
        advance_slow = !advance_slow;
    }
    return false;
}

// Reverse only the prefix needed by unplaced owners in this collection.
// Records have an additional canonical key; non-record queries must not
// need libclang to identify them. Preserve the first row for each alias.
Dependency_Owners :: struct {
    rows: Address_Map;
    scanned: s64;
    identities: s64;
}

index_dependency_owner :: (
    generation: *Generator_State,
    owners: *Dependency_Owners,
    candidate: *Declaration,
    row: *Source_Type_Row,
) -> bool {
    if !candidate || map_contains(*owners.rows, candidate) return true;
    if map_set(*owners.rows, candidate, row) return true;
    report_error(generation, "Bindings_Generator: could not index a C type owner.");
    return false;
}

demand_c_type_owner :: (
    generation: *Generator_State,
    owner: *Declaration,
    owners: *Dependency_Owners,
    requested: *Address_Map,
    demands: *[..] *Source_Type_Row,
) -> bool {
    if owner.decl_flags & .OMIT_FROM_OUTPUT || map_contains(*generation.parse.placed, owner) return true;

    // A promoted anonymous member is already placed in its enclosing record.
    // Re-admitting it globally would clear its parent and publish a second body.
    if owner.kind == .STRUCT && owner.parent && owner.parent.kind == .STRUCT
        && owner.decl_flags & .IS_ANONYMOUS return true;

    // Macro evaluation can introduce enum identities during the walk.
    if owners.identities != generation.parse.by_usr.count {
        if owners.scanned dispose_address_map(*owners.rows);
        owners.scanned = 0;
        owners.identities = generation.parse.by_usr.count;
    }
    source_row := cast(*Source_Type_Row) map_find(*owners.rows, owner);
    while !source_row && owners.scanned < generation.parse.source_types.rows.count {
        row := *generation.parse.source_types.rows[owners.scanned];
        owners.scanned += 1;
        candidate := find_by_usr(generation, row.usr);
        if !index_dependency_owner(generation, owners, candidate, row) return false;
        if candidate == owner source_row = row;
        if owner.kind == .STRUCT && (row.kind == .StructDecl || row.kind == .ClassDecl || row.kind == .UnionDecl)
            && clang_Cursor_isAnonymous(row.cursor)
        {
            record_usr := record_key(generation, row.cursor);
            if !generation.success return false;
            record := find_by_usr(generation, record_usr);
            if !index_dependency_owner(generation, owners, record, row) return false;
            if record == owner source_row = row;
        }
    }
    if !source_row || map_contains(requested, source_row) return true;
    if !map_set(requested, source_row, source_row) {
        report_error(generation, "Bindings_Generator: could not record a required C type owner.");
        return false;
    }
    array_add(demands, source_row);
    return true;
}

// These leaves have no edges for either the owner or dependency walk.
// This says nothing about ABI suitability, which still needs admission.
dependency_scalar_leaf :: (type: *CType) -> bool {
    return type && !type.type_of_struct && !type.type_of_enum && !type.type_of_typedef
        && !type.type_of_function && !type.pointer_to && !type.array_element_type;
}

collect_graph_type_dependencies :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    extra: [] *Declaration,
    demands: *[..] *Source_Type_Row,
    selected_function: *Function = null,
    selected_mode: Arg_Print_Mode = .FOREIGN_DECLARATION,
    include_global := true,
) -> bool {
    pending: Dependency_Stack;
    pending.nodes.allocator = generation.allocator;
    defer array_free(pending.nodes);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    visits: *Dependency_Visit_Block;
    defer {
        dispose_address_map(*seen);
        while visits {
            previous := visits.previous;
            free(visits, generation.allocator);
            visits = previous;
        }
    }
    owners, records: Dependency_Owners;
    owners.rows.allocator = generation.allocator;
    records.rows.allocator = generation.allocator;
    defer dispose_address_map(*owners.rows);
    defer dispose_address_map(*records.rows);
    requested: Address_Map;
    requested.allocator = generation.allocator;
    defer dispose_address_map(*requested);
    // A user hook could change an edge between enqueue and visit.
    pending.inert_leaves = !context.logger && !draft_can_call_user_code(generation);
    if include_global
        for generation.generator.global_scope.members {
            if !push_dependency_node(
                generation, *pending, .DECLARATION, it,
                required = it.kind != .MACRO_DEFINITION,
            ) return false;
        }
    for extra {
        if selected_mode != .INNER_WRAPPER_CALL
            && !push_dependency_node(
                generation, *pending, .TYPE, it.type,
                type_use = ifx selected_mode == .FOREIGN_DECLARATION
                    then C_Type_Use.C_PARAMETER
                    else C_Type_Use.JAI_WRAPPER_VALUE,
            )
        {
            return false;
        }
        if selected_mode == .FOREIGN_DECLARATION && it.expression {
            info := info_of(generation, it);
            source_context: C_Source_Context = ifx info then info.source_context else .{};
            if !push_dependency_node(
                generation, *pending, .EXPRESSION, it.expression, source_context,
            ) return false;
        }
    }
    if selected_function && selected_mode != .INNER_WRAPPER_CALL
        && selected_function.type && selected_function.type.type_of_function
    {
        if !push_dependency_node(
            generation, *pending, .TYPE,
            selected_function.type.type_of_function.return_type,
            type_use = ifx selected_mode == .FOREIGN_DECLARATION
                then C_Type_Use.C_RESULT
                else C_Type_Use.JAI_WRAPPER_VALUE,
        ) return false;
    }
    while pending.nodes.count {
        node := pending.nodes[pending.nodes.count - 1];
        pending.nodes.count -= 1;
        head := cast(*Dependency_Visit) map_find(*seen, node.pointer);
        visit := head;
        while visit && !dependency_node_use_matches(*visit.node, *node) visit = visit.previous;
        if visit continue;
        if !visits || visits.used == visits.entries.count {
            block := New(Dependency_Visit_Block, initialized = false, allocator = generation.allocator);
            if !block {
                report_error(generation, "Bindings_Generator: could not allocate dependency visit state.");
                return false;
            }
            block.previous = visits;
            block.used = 0;
            visits = block;
        }
        visit = *visits.entries[visits.used];
        visits.used += 1;
        visit.node = node;
        visit.previous = head;
        if !map_set(*seen, node.pointer, visit) {
            report_error(generation, "Bindings_Generator: could not index dependency visit state.");
            return false;
        }
        if node.kind == {
            case .DECLARATION;
                decl := cast(*Declaration) node.pointer;
                if decl.decl_flags & .OMIT_FROM_OUTPUT continue;
                info := info_of(generation, decl);
                if decl.kind == .MACRO_DEFINITION && info && info.has_source_input
                    && !info.source_projection_snapshot && !info.source_demand
                    && generation.generator.options.system_types_to_include.count
                {
                    // A macro-only system typedef has no declaration edge yet.
                    // Admit explicitly requested cast targets before typing the
                    // first preview; a failed type check leaves no parsed demand.
                    tokens := c_source_token_range_view(generation, info.source_tokens);
                    for token, index: tokens {
                        if token.text != "(" continue;
                        end, name := c_cast_type_ahead(
                            generation, bindings, tokens, index, info.source_context.lookup_scope,
                        );
                        if end <= index || !array_find(generation.generator.options.system_types_to_include, name) continue;
                        if !find_source_demand(generation, bindings, name, demands, *requested,
                            is_cast = true, source_scope = info.source_context.lookup_scope) return false;
                    }
                }
                if decl.kind == .MACRO_DEFINITION && info && info.source_demand {
                    // Source cast owners are collected from the selected
                    // demand for this binding batch, not from its visitor-era
                    // preview.
                    _ := evaluate_c_macro_integer(generation, decl, bindings);
                    if !generation.success return false;
                }
                source_context: C_Source_Context = ifx info then info.source_context else .{};
                if decl.kind == .MACRO_DEFINITION && info && info.source_demand {
                    for source_node: info.source_demand.nodes {
                        if source_node.kind != .CAST && source_node.kind != .ZERO
                            continue;
                        if !find_source_demand(
                            generation,
                            bindings,
                            source_node.text,
                            demands,
                            *requested,
                            is_cast = true,
                            source_scope = source_context.lookup_scope,
                            required = node.required,
                        ) return false;
                    }
                }
                declaration_type_use: C_Type_Use = .OBJECT_STORAGE;
                if decl.kind == .TYPEDEF || decl.kind == .STRUCT
                    || decl.kind == .ENUM
                {
                    declaration_type_use = .TYPE_DECLARATION;
                } else if decl.kind == .MACRO_DEFINITION {
                    declaration_type_use = .VALUE_EXPRESSION;
                }
                expression_is_output := decl.kind == .MACRO_DEFINITION
                    || (decl.parent && decl.parent.kind == .ENUM);
                if (decl.kind != .FUNCTION && !push_dependency_node(
                    generation, *pending, .TYPE, decl.type,
                    required = node.required,
                    type_use = declaration_type_use,
                ))
                    || (expression_is_output && !push_dependency_node(
                        generation, *pending, .EXPRESSION, decl.expression,
                        source_context, node.required,
                    )) return false;
                if decl.kind == .STRUCT {
                    for (cast(*Struct) decl).declarations
                        if !push_dependency_node(
                            generation, *pending, .DECLARATION, it,
                            required = node.required
                                && it.kind != .MACRO_DEFINITION,
                        ) return false;
                } else if decl.kind == .ENUM {
                    // Ordinary enumerators share the scalar backing and
                    // carry literals. Visitor edits can add other edges.
                    scalar := pending.inert_leaves && dependency_scalar_leaf(decl.type);
                    for (cast(*Enum) decl).enumerates {
                        if scalar && it && it.kind == .DECLARATION && it.type == decl.type
                            && (!it.expression || it.expression.kind == .LITERAL) continue;
                        if !push_dependency_node(
                            generation, *pending, .DECLARATION, it,
                            required = node.required
                                && it.kind != .MACRO_DEFINITION,
                        ) return false;
                    }
                } else if decl.kind == .NAMESPACE {
                    for (cast(*Namespace) decl).declarations
                        if !push_dependency_node(
                            generation, *pending, .DECLARATION, it,
                            required = node.required
                                && it.kind != .MACRO_DEFINITION,
                        ) return false;
                }
            case .TYPE;
                type := cast(*CType) node.pointer;
                owner: *Declaration;
                if type.type_of_typedef owner = cast(*Declaration) type.type_of_typedef;
                else if type.type_of_struct owner = cast(*Declaration) type.type_of_struct;
                else if type.type_of_enum owner = cast(*Declaration) type.type_of_enum;
                if owner && node.type_use != .OBJECT_POINTEE {
                    if node.required && !demand_c_type_owner(
                        generation, owner, ifx owner.kind == .STRUCT then *records else *owners,
                        *requested, demands,
                    ) return false;
                    if !push_dependency_node(
                        generation, *pending, .DECLARATION, owner,
                        required = node.required,
                    ) return false;
                }
                if type.pointer_to {
                    pointee_use := C_Type_Use.OBJECT_POINTEE;
                    if dependency_type_contains_callable(
                        generation, type.pointer_to,
                    ) {
                        pointee_use = .CALLABLE;
                    }
                    if !generation.success || !push_dependency_node(
                        generation, *pending, .TYPE, type.pointer_to,
                        required = node.required, type_use = pointee_use,
                    ) return false;
                }
                if type.array_element_type && !push_dependency_node(
                    generation, *pending, .TYPE, type.array_element_type,
                    required = node.required, type_use = .OBJECT_STORAGE,
                ) return false;
                if type.type_of_function {
                    function := type.type_of_function;
                    if !push_dependency_node(
                        generation, *pending, .TYPE, function.return_type,
                        required = node.required, type_use = .C_RESULT,
                    ) return false;
                    for function.arguments
                        if !push_dependency_node(
                            generation, *pending, .TYPE, it.type,
                            required = node.required, type_use = .C_PARAMETER,
                        ) return false;
                }
            case .EXPRESSION;
                expression := cast(*Expression) node.pointer;
                if expression.kind == {
                    case .IDENTIFIER;
                        identifier := cast(*Identifier) expression;
                        if !find_source_demand(
                            generation, bindings, identifier.name, demands, *requested,
                            source_scope = node.source_context.lookup_scope,
                            required = node.required,
                        ) return false;
                        dependency := macro_expression_dependency(bindings, expression);
                        if dependency.status == .FOUND
                            && dependency.declaration.kind == .MACRO_DEFINITION
                        {
                            if !push_dependency_node(
                                generation, *pending, .EXPRESSION,
                                dependency.declaration.expression,
                                node.source_context, node.required,
                            ) return false;
                        }
                    case .TYPE_CAST;
                        type_cast := cast(*Type_Cast) expression;
                        if !find_source_demand(
                            generation, bindings, type_cast.type_name, demands, *requested,
                            true, node.source_context.lookup_scope,
                            node.required,
                        ) return false;
                        dependency := macro_expression_dependency(
                            bindings, expression,
                        );
                        if dependency.status == .FOUND
                            && dependency.declaration.kind == .MACRO_DEFINITION
                        {
                            if !push_dependency_node(
                                generation, *pending, .EXPRESSION,
                                dependency.declaration.expression,
                                node.source_context, node.required,
                            ) return false;
                        }
                        if !push_dependency_node(
                            generation, *pending, .EXPRESSION, type_cast.operand,
                            node.source_context, node.required,
                        ) return false;
                    case .PARENTHESES;
                        if !push_dependency_node(
                            generation, *pending, .EXPRESSION, (cast(*Parentheses) expression).inner,
                            node.source_context, node.required,
                        ) return false;
                    case .UNARY_OPERATOR;
                        if !push_dependency_node(
                            generation, *pending, .EXPRESSION, (cast(*Unary_Operator) expression).operand,
                            node.source_context, node.required,
                        ) return false;
                    case .BINARY_OPERATOR;
                        binary := cast(*Binary_Operator) expression;
                        if !push_dependency_node(
                            generation, *pending, .EXPRESSION, binary.left,
                            node.source_context, node.required,
                        ) || !push_dependency_node(
                            generation, *pending, .EXPRESSION, binary.right,
                            node.source_context, node.required,
                        ) return false;
                    case .STRUCT_LITERAL;
                        literal := cast(*Struct_Literal) expression;
                        for literal.arguments if !push_dependency_node(
                            generation, *pending, .EXPRESSION, it,
                            node.source_context, node.required,
                        ) return false;
                }
        }
        if !generation.success return false;
    }
    return generation.success;
}

settle_graph_type_dependencies :: (
    generation: *Generator_State,
    extra: [] *Declaration = .[],
    final_bindings: *Current_Bindings = null,
    selected_function: *Function = null,
    selected_mode: Arg_Print_Mode = .FOREIGN_DECLARATION,
    initial_bindings: *Current_Bindings = null,
    reusable_globals: *Current_Bindings = null,
) -> bool {
    // A split, proven selection needs only its additional dependencies, just
    // like an existing signature selected without a callback. Any admission
    // retires that proof before visiting the newly admitted graph.
    include_global := !selected_function || (generation.generator.options.get_func_args_for_printing != null
        && !(initial_bindings && initial_bindings.globals && initial_bindings.globals.signature));
    while generation.success {
        callback_ran := include_global && visit_declarations(generation);
        if !generation.success return false;
        if callback_ran {
            if reusable_globals current_bindings_dispose(reusable_globals);
            if initial_bindings {
                current_bindings_dispose(initial_bindings);
                initial_bindings = null;
            }
            continue;
        }

        batch: Current_Bindings;
        if initial_bindings {
            batch = initial_bindings.*;
            initial_bindings.* = .{allocator = generation.allocator};
            initial_bindings = null;
        } else {
            root_members: [..] *Declaration;
            root_members.allocator = generation.allocator;
            global_only := !selected_function && !extra.count;
            if !global_only {
                for generation.generator.global_scope.members array_add(*root_members, it);
                for extra array_add(*root_members, it);
            }
            if selected_mode != .INNER_WRAPPER_CALL {
                for extra {
                    if it.type && !collect_callback_type_owners(
                        generation, it.type, *root_members,
                        ifx selected_mode == .FOREIGN_DECLARATION
                            then C_Type_Use.C_PARAMETER
                            else .JAI_WRAPPER_VALUE,
                    ) {
                        array_free(root_members);
                        return false;
                    }
                    if selected_mode == .FOREIGN_DECLARATION && it.expression
                        && !collect_callback_expression_owners(
                            generation, it.expression, *root_members,
                        )
                    {
                        array_free(root_members);
                        return false;
                    }
                }
                if selected_function && selected_function.type
                    && selected_function.type.type_of_function
                    && !collect_callback_type_owners(
                        generation,
                        selected_function.type.type_of_function.return_type,
                        *root_members,
                        ifx selected_mode == .FOREIGN_DECLARATION
                            then C_Type_Use.C_RESULT
                            else .JAI_WRAPPER_VALUE,
                    )
                {
                    array_free(root_members);
                    return false;
                }
            }
            built := ifx global_only then current_global_bindings_build(generation, *batch)
                else current_bindings_build(*batch, root_members, generation.allocator, generation.generator);
            // Native type queries below can observe this frame via the binding batch.
            // Do not leave a stale owner in it after releasing the temporary roots.
            array_reset(*root_members);
            if !built.succeeded {
                current_bindings_dispose(*batch);
                report_error(generation, built.cause);
                return false;
            }
        }
        demands: [..] *Source_Type_Row;
        demands.allocator = generation.allocator;
        if !collect_graph_type_dependencies(
            generation, *batch, extra, *demands, selected_function, selected_mode, include_global,
        ) {
            array_free(demands);
            current_bindings_dispose(*batch);
            return false;
        }
        if demands.count {
            current_bindings_dispose(*batch);
            // Admissions may change the graph and invoke arbitrary visitors.
            if reusable_globals current_bindings_dispose(reusable_globals);
            for demands admit_source_type(generation, it);
            array_free(demands);
            if !generation.success return false;
            include_global = true;
            // The next iteration visits the newly admitted declarations with
            // no read batch held across arbitrary user mutation.
            continue;
        }
        array_free(demands);
        if final_bindings {
            batch.globals_settled = !selected_function && !extra.count;
            final_bindings.* = batch;
        } else {
            current_bindings_dispose(*batch);
        }
        return true;
    }
    return false;
}

// A plain object pointer has no required owner. Even an opaque pointee
// is classified by exact declaration identity, not a local name. Callable
// targets and arrays have their own dependency roles.
signature_type_is_settled :: (
    generation: *Generator_State, globals: *Current_Bindings, type: *CType,
) -> bool {
    // Every alias must already be a visible global root. Bound a malformed
    // alias cycle by the number of distinct owners it could traverse.
    remaining := globals.rows.count;
    current := type;
    while current {
        if current.type_of_struct || current.type_of_enum
            || current.type_of_function || current.array_element_type return false;
        target := current.pointer_to;
        if !current.type_of_typedef {
            return !target || (!target.pointer_to && !target.array_element_type
                && !dependency_type_contains_callable(generation, target));
        }
        alias := cast(*Declaration) current.type_of_typedef;
        if !remaining || target || alias.kind != .TYPEDEF || alias.parent
            || !map_contains(*generation.parse.placed, alias)
            || current_bindings_lookup_owner(globals, alias).status != .FOUND return false;
        remaining -= 1;
        current = alias.type;
    }
    return false;
}

// A dependency admission drops globals before it can visit the new graph.
// Selectors, loggers and allocation hooks could edit it without admission.
signature_globals_are_stable :: (generation: *Generator_State, globals: *Current_Bindings) -> bool {
    return globals && globals.globals_settled && !generation.generator.options.get_func_args_for_printing
        && !context.logger && !draft_can_call_user_code(generation);
}

// Only borrow the global view if capture and admission cannot consult
// parameter names or place owners. A hook could invalidate this proof
// between selection and admission, even without an argument selector.
signature_is_settled :: (
    generation: *Generator_State, function: *Function, globals: *Current_Bindings,
) -> bool {
    if function.decl_flags & .NEEDS_ARGUMENT_WRAPPER || !signature_globals_are_stable(generation, globals) return false;
    type := function.type.type_of_function;
    if !signature_type_is_settled(generation, globals, type.return_type) return false;
    for type.arguments {
        if !it || it.kind != .DECLARATION || it.expression
            || !signature_type_is_settled(generation, globals, it.type) return false;
    }
    return true;
}

Function_Emission_State :: enum { UNSEEN; ACTIVE; READY; }

prepare_function_body :: (
    generation: *Generator_State, function: *Function,
    selectors: *Selector_Batch = null,
) -> bool {
    info := register_declaration(generation, cast(*Declaration) function);
    if !info return false;
    if info.function_emission_state == .READY return true;
    if !function.type || !function.type.type_of_function {
        info.function_emission_state = .READY;
        return true;
    }
    if info.function_emission_state == .ACTIVE {
        report_error(generation, "Bindings_Generator: recursive printing demand for %.", function.name);
        return false;
    }
    info.function_emission_state = .ACTIVE;
    reusable_globals := ifx selectors then selectors.globals else null;
    if signature_is_settled(generation, function, reusable_globals) {
        type := function.type.type_of_function;
        selected := capture_function_emission_use(
            generation, function, type, .FOREIGN_DECLARATION, type.arguments, reusable_globals,
        );
        if !generation.success || !admit_function_emission_use(
            generation, reusable_globals, function, .FOREIGN_DECLARATION, type.arguments, selected, selectors,
        ) return false;
        info.function_emission_state = .READY;
        return true;
    }
    arguments: [..] *Declaration;
    arguments.allocator = generation.allocator;
    defer array_free(arguments);
    bindings: Current_Bindings;
    defer current_bindings_dispose(*bindings);
    foreign_selected, foreign_use := function_arguments(
        generation, function, .FOREIGN_DECLARATION, *arguments, *bindings, selectors,
    );
    if !foreign_selected return false;
    if !foreign_use.owner || foreign_use.value < 0
        || foreign_use.value >= foreign_use.owner.function_uses.count
    {
        report_error(generation, "Bindings_Generator: selected foreign function use has no captured owner.");
        return false;
    }
    foreign := foreign_use.owner.function_uses[foreign_use.value];
    if foreign.decl_flags & .NEEDS_ARGUMENT_WRAPPER {
        current_bindings_dispose(*bindings);
        arguments.count = 0;
        outer_selected, _ := function_arguments(
            generation, function, .OUTER_WRAPPER, *arguments, *bindings, selectors,
        );
        if !outer_selected return false;

        current_bindings_dispose(*bindings);
        arguments.count = 0;
        inner_selected, _ := function_arguments(
            generation, function, .INNER_WRAPPER_CALL, *arguments, *bindings, selectors,
        );
        if !inner_selected return false;
    }
    if !generation.success return false;
    info.function_emission_state = .READY;
    return true;
}

prepare_function_bodies :: (generation: *Generator_State, globals: *Current_Bindings) -> bool {
    selectors: Selector_Batch;
    selectors.globals = globals;
    defer dispose_callback_text_walk(*selectors.frozen);
    // Test for hooks before any allocation: a hook can remove itself.
    if signature_globals_are_stable(generation, globals) {
        if !initialize_prepared_c_record_builder(*selectors.layouts, generation) return false;
        selectors.layout_sources = signature_sources(*generation.parse);
    }
    defer if selectors.layouts.generation dispose_prepared_c_record_builder(*selectors.layouts);
    pending: [..] *Declaration;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    index := 0;
    next := 0;
    while generation.success {
        while index < generation.generator.global_scope.members.count {
            array_add(*pending, generation.generator.global_scope.members[index]);
            index += 1;
        }
        if next == pending.count return true;
        declaration := pending[next];
        next += 1;
        if !declaration || declaration.decl_flags & .OMIT_FROM_OUTPUT continue;
        visit := map_visit(*seen, declaration);
        if visit == .REPEAT continue;
        if visit == .FAILED {
            report_error(generation, "Bindings_Generator: could not track argument callback owners.");
            return false;
        }
        if declaration.kind == .FUNCTION {
            function := cast(*Function) declaration;
            if !function.type || !function.type.type_of_function continue;
            if !prepare_function_body(generation, function, *selectors) return false;
        } else if declaration.kind == .NAMESPACE {
            for (cast(*Namespace) declaration).declarations array_add(*pending, it);
        } else if declaration.kind == .STRUCT {
            for (cast(*Struct) declaration).declarations array_add(*pending, it);
        }
    }
    return false;
}

Default_Expression_Frame :: struct {
    expression: *Expression;
    exiting: bool;
    source_context: C_Source_Context;
}

validate_default_casts :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    arguments: [] *Declaration,
    function: *Declaration,
    macros_prepared: bool,
) -> bool {
    info := register_declaration(generation, function);
    if !info return false;
    pending: [..] Default_Expression_Frame;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    for arguments {
        argument_info := info_of(generation, it);
        source_context: C_Source_Context = ifx argument_info
            then argument_info.source_context else .{};
        if it.expression {
            array_add(*pending, .{
                expression = it.expression,
                source_context = source_context,
            });
        }
    }
    while pending.count {
        frame := pending[pending.count - 1];
        pending.count -= 1;
        expression := frame.expression;
        if frame.exiting {
            if !map_set(*seen, expression, null) {
                report_error(generation, "Bindings_Generator: could not complete default expression validation.");
                return false;
            }
            continue;
        }
        if map_contains(*seen, expression) {
            active := map_find(*seen, expression);
            if active {
                report_error(generation, "Bindings_Generator: a default expression contains a cyclic node.");
                return false;
            }
            continue;
        }
        if !map_set(*seen, expression, expression) {
            report_error(generation, "Bindings_Generator: could not track default expression validation.");
            return false;
        }
        array_add(*pending, .{
            expression = expression,
            exiting = true,
            source_context = frame.source_context,
        });
        child: *Expression;
        if expression.kind == .TYPE_CAST {
            dependency := macro_expression_dependency(bindings, expression);
            if dependency.status == .FOUND && !macros_prepared {
                // A selector can disable itself. A plain signature cannot
                // use the preceding signature's publication status. Prepare
                // its view only if a default actually names a macro.
                discard_signature_closure(bindings.globals);
                if !prepare_macro_publications(generation, bindings) return false;
                macros_prepared = true;
            }
            type_cast := cast(*Type_Cast) expression;
            target_result := resolve_c_cast_target(
                generation, bindings, type_cast.type_name, frame.source_context.lookup_scope,
            );
            if target_result.status == .ALLOCATION_FAILED {
                report_error(generation, target_result.cause);
                return false;
            }
            if dependency.status == .FOUND {
                dependency_info := info_of(generation, dependency.declaration);
                if !dependency_info {
                    report_error(generation, "Bindings_Generator: default cast macro metadata is missing.");
                    return false;
                }
                if dependency_info.macro_publication != .PUBLISHED_TYPE && target_result.declaration
                    target_result = type_lookup_blocked();
            }
            if target_result.status != .FOUND || !target_result.rendered_name || !target_result.type {
                if target_result.cause {
                    report_error(generation, "Bindings_Generator: default cast target % has no admitted canonical type owner (status %): %.", type_cast.type_name, target_result.status, target_result.cause);
                } else {
                    report_error(generation, "Bindings_Generator: default cast target % has no emitted canonical type owner (status %).", type_cast.type_name, target_result.status);
                }
                return false;
            }
            if !require_c_type(
                generation, bindings, target_result.type,
                .VALUE_EXPRESSION, cast(*Declaration) function,
            ) return false;
            if !add_type_cast_target(
                generation, info, expression, target_result.declaration,
                target_result.rendered_name, type_cast.type_name,
                target_result.type, frame.source_context,
            ) return false;
            // A callback may select a source type before the dependency pass
            // admits its declaration. Freeze the selected form exactly once,
            // after its visitor and before another callback can change it.
            if info.prepared_function_emission {
                for *captured: info.prepared_function_emission.type_owners {
                    if captured.expression != expression || captured.status != .ABSENT
                        || !captured.source_owner || captured.source_owner != target_result.source_owner
                        || captured.source_context.lookup_scope != frame.source_context.lookup_scope continue;
                    captured.status = .FOUND;
                    captured.declaration = target_result.declaration;
                    if captured.declaration captured.parent = captured.declaration.parent;
                    captured.rendered_name = copy_operation_string(generation, target_result.rendered_name);
                    captured.type_form = capture_emitted_c_type_product(generation, target_result.type);
                    if !generation.success || !captured.type_form return false;
                }
            }
            child = type_cast.operand;
        } else if expression.kind == .PARENTHESES child = (cast(*Parentheses) expression).inner;
        else if expression.kind == .UNARY_OPERATOR child = (cast(*Unary_Operator) expression).operand;
        else if expression.kind == .BINARY_OPERATOR {
            binary := cast(*Binary_Operator) expression;
            child = binary.left;
            if binary.right array_add(*pending, .{
                expression = binary.right,
                source_context = frame.source_context,
            });
        } else if expression.kind == .STRUCT_LITERAL {
            for (cast(*Struct_Literal) expression).arguments {
                if it array_add(*pending, .{
                    expression = it,
                    source_context = frame.source_context,
                });
            }
        }
        if child array_add(*pending, .{
            expression = child,
            source_context = frame.source_context,
        });
        if !generation.success return false;
    }
    return generation.success;
}

validate_printed_default_types :: (generation: *Generator_State, bindings: *Current_Bindings) -> bool {
    for generation.info.keys {
        if !it continue;
        info := cast(*Declaration_Info) generation.info.values[it_index];
        if info.function_emission_state != .READY continue;
        fact := info.type_cast_targets;
        while fact {
            if fact.declaration && fact.source_name {
                resolved := current_bindings_lookup_owner(bindings, fact.declaration);
                if resolved.status == .ALLOCATION_FAILED {
                    report_error(generation, resolved.cause);
                    return false;
                }
                if resolved.status != .FOUND || resolved.declaration != fact.declaration
                    || resolved.declaration.output_name != fact.declaration_output_name
                {
                    report_error(generation, "Bindings_Generator: a later callback changed the already selected default cast type %.", fact.source_name);
                    return false;
                }
            }
            fact = fact.next;
        }
    }
    return generation.success;
}
