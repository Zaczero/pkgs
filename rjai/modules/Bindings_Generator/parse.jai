// Turns the translation unit libclang parses from the source files into the
// declaration tree in the operation's public Generator.

#scope_module

Macro_Publication_State :: enum u8 {
    UNSEEN;
    ACTIVE;
    PUBLISHED_VALUE;
    PUBLISHED_TYPE;
    REJECTED;
}

Source_Type_Row :: struct {
    name: string;
    qualified_name: string;
    lookup_scope: string;
    cursor: CXCursor;
    usr: string;
    kind: CXCursorKind;
}

Source_Enum_Value_Row :: struct {
    name: string;
    qualified_name: string;
    usr: string;
    cursor: CXCursor;
    enum_owner: *Source_Type_Row;
}

Source_Value_Row :: struct {
    name: string;
    usr: string;
    cursor: CXCursor;
    kind: CXCursorKind;
    next: *Source_Value_Row;
}

Source_Type_Index :: struct {
    by_qualified_name: Name_Map;
    by_tag_qualified_name: Name_Map;
    enum_values_by_qualified_name: Name_Map;
    pending_values_by_name: Name_Map;
    values_by_qualified_name: Name_Map;
    rows: [..] Source_Type_Row;
    enum_values: [..] Source_Enum_Value_Row;
    values: [..] Source_Value_Row;
    allocator: Allocator;
}

Macro_Definition_Input :: struct {
    name: string;
    cursor: CXCursor;
    function_like: bool;
    user_definition: bool;
    next_name: *Macro_Definition_Input;
}

Macro_Query :: struct {
    name: string;
    probe_name: string;
    found_definition: bool;
    defined: bool;
    compiler_builtin: bool;
    had_function_like_definition: bool;
    user_function_like_definition: bool;
    unique_function_recipe: C_Source_Token_Range;
}

Type_Lookup_Status :: enum u8 {
    FOUND;
    ABSENT;
    BLOCKED;
    AMBIGUOUS;
    MALFORMED;
    ALLOCATION_FAILED;
}

Type_Lookup_Result :: struct {
    status: Type_Lookup_Status;
    declaration: *Declaration;
    type: *CType;
    source_owner: *Source_Type_Row;
    source_type: CXType;
    source_pointee_type: CXType;
    rendered_name: string;
    cause: string;
}

Float_Lexical_Query :: struct {
    token: string;
    name: string;
    line: u32;
    type_column: u32;
    value_column: u32;
    width: u8;
    bits: u64;
    ready: bool;
    status: C_Integer_Status;
    reason: string;
}

Effective_Macro :: struct {
    name: string;
    cursor: CXCursor;
    function_like: bool;
    user_definition: bool;
    declaration: *Declaration;
    replacement_tokens: C_Source_Token_Range;
    source_context: C_Source_Context;
}

Type_Cast_Target :: struct {
    expression: *Expression;
    type: *CType;
    declaration: *Declaration;
    declaration_output_name: string;
    rendered_name: string;
    source_name: string;
    source_context: C_Source_Context;
    next: *Type_Cast_Target;
}

Expression_Snapshot_Node :: struct {
    index: s64;
    expression: *Expression;
    kind: C_Kind;
    literal_kind: Literal_Kind;
    raw_value: string;
    enum_type: *Enum;
    enum_value: *Declaration;
    enum_owner: *Enum;
    enum_value_output_name: string;
    enum_value_flags: Declaration_Flags;
    enum_owner_output_name: string;
    enum_owner_declaration_flags: Declaration_Flags;
    enum_owner_flags: Enum.Enum_Flags;
    identifier_name: string;
    identifier_declaration: *Declaration;
    identifier_selected_declaration: *Declaration;
    identifier_declaration_output_name: string;
    identifier_declaration_flags: Declaration_Flags;
    identifier_declaration_kind: C_Kind;
    identifier_parent: *Declaration;
    identifier_parent_kind: C_Kind;
    identifier_parent_output_name: string;
    identifier_parent_flags: Declaration_Flags;
    identifier_parent_enum_anonymous: bool;
    operation: string;
    type_name: string;
    struct_type: *CType;
    child_start: s64;
    child_count: s64;
}

Expression_Snapshot :: struct {
    nodes: [..] Expression_Snapshot_Node;
    children: [..] *Expression;
    by_expression: Address_Map;
    track_identifier_owners: bool;
}

Function_Type_Owner_Snapshot :: struct {
    declaration: *Declaration;
    expression: *Expression;
    source_owner: *Source_Type_Row;
    status: Type_Lookup_Status;
    type_form: *Emitted_C_Type;
    parent: *Declaration;
    source_name: string;
    rendered_name: string;
    source_context: C_Source_Context;
}

// Per-declaration facts the printer needs and the public records do not
// carry. Keyed by declaration; a declaration a visitor creates or copies has
// none, and prints with defaults.
Declaration_Info :: struct {
    flattened_tag: bool; // Nested tag placed in the generated global scope.
    start_line:     u32;
    end_line:       u32;
    bit_width:      s32 = -1;
    offset_in_bits: s64 = -1;
    // Non-owning CXType, valid only while the operation's translation unit lives.
    source_type: CXType;
    // The public graph root to which source_type was attached. A visitor that
    // replaces the declaration's type starts a new graph owner and must not
    // inherit the old source witness.
    source_type_graph: *CType;
    source_size: s64;
    source_alignment: s64;
    // Nonzero for a C typedef alignment not carried by the converted type.
    // Even a typedef folded into its record/enum can carry this distinction.
    typedef_alignment: s64;
    typedef_integer: Number_Flags;
    typedef_callback: CXCallingConv = .Invalid;
    source_is_signed: bool;
    source_record_flags: Struct.Struct_Flags;
    source_record_member_count: s64;
    source_empty_cpp_record: bool;
    has_source_type: bool;
    has_source_layout: bool;
    has_source_record_flags: bool;
    source_index:   s64;
    enum_constant: C_Integer_Value;
    enum_source_type: C_Integer_Type;
    enum_preview: string;
    has_enum_constant: bool;
    enum_fixed_known: bool;
    enum_fixed: bool;
    enum_source_cursor: CXCursor;
    enum_projection_member: *Declaration;
    source_macro_owner: *Declaration;
    source_tokens: C_Source_Token_Range;
    has_source_input: bool;
    source_demand: *C_Parsed_Demand;
    // Compound field receipts borrow the operation-owned scalar demands.
    source_compound_demands: [..] *C_Parsed_Demand;
    source_constructor: *Function;
    cpp_value_record: enum u8 { NONE; CONSTRUCTED; EXTERNAL; }
    source_context: C_Source_Context;
    source_initializer_cursor: CXCursor;
    source_projection_root: *Expression;
    source_projection_snapshot: *Expression_Snapshot;
    source_preview: *Expression;
    source_preview_kind: Literal_Kind;
    preserve_nominal_cast_root: bool;
    macro_publication: Macro_Publication_State = .UNSEEN;
    type_cast_targets: *Type_Cast_Target;
    visitor_called: bool;
    visitor_stopped: bool;
    external_integer: *CType;
    emitted_integer_enum: *Declaration; // Provider witnessed on a rendered field or C parameter.
    external_callback: bool;
    external_check_requested: bool;
    function_emission_state: Function_Emission_State;
    prepared_function_emission: *Prepared_Function_Emission;
}

Parse_State :: struct {
    unit: CXTranslationUnit;
    float_unit: CXTranslationUnit;
    main_file_name: string;
    synthetic_file: CXFile;
    synthetic_helper_first_line: u32;
    cxx_input: bool;
    linux_cpp_value_abi: bool;
    source_types: Source_Type_Index;
    macro_definitions: [..] Macro_Definition_Input;
    macro_definition_by_name: Name_Map;
    initializer_macros: [..] Effective_Macro;
    effective_macros: [..] Effective_Macro;
    effective_macro_by_name: Name_Map;
    source_tokens: [..] Macro_Token;
    float_lexical_queries: [..] Float_Lexical_Query;
    float_query_by_token: Name_Map;
    source_policy_files: [..] *C_Source_Policy_File;
    source_policy_by_file: Address_Map;

    // Declarations by the USR of their canonical cursor.
    by_usr: Name_Map;
    // Macros and enum values by C name, for resolving macro references.
    by_c_name: Name_Map;
    // Every declaration placed in the global scope or a namespace.
    placed: Address_Map;

    macros: [..] *Declaration;
    // Comments already attached, by file and offset.
    claimed_comments: Name_Map;

    source_counter: s64;
    projection_replacements: s64;
}

info_of :: (generation: *Generator_State, decl: *Declaration) -> *Declaration_Info {
    info := map_find(*generation.info, decl);
    return cast(*Declaration_Info) info;
}

source_type_witness_for_declaration :: (
    generation: *Generator_State,
    declaration: *Declaration,
) -> CXType {
    if !generation.success || !declaration return .{};
    info := info_of(generation, declaration);
    if !info || !info.has_source_type || !info.source_type_graph
        || declaration.type != info.source_type_graph
    {
        return .{};
    }
    return info.source_type;
}

register_declaration :: (generation: *Generator_State, decl: *Declaration) -> *Declaration_Info {
    if !generation.success return null;
    info := info_of(generation, decl);
    if info return info;
    info = New(Declaration_Info, allocator = generation.allocator);
    if !info {
        report_error(generation, "Bindings_Generator: could not allocate declaration metadata.");
        return null;
    }
    if !map_set(*generation.info, decl, info) {
        free(info, generation.allocator);
        report_error(generation, "Bindings_Generator: could not store declaration metadata.");
        return null;
    }
    return info;
}

record_source_preview :: (generation: *Generator_State, info: *Declaration_Info, literal: *Literal) -> bool {
    if !generation.success || !info || !literal return false;
    if !record_source_projection(generation, info, cast(*Expression) literal) return false;
    info.source_preview_kind = literal.literal_kind;
    return true;
}

record_source_projection :: (
    generation: *Generator_State,
    info: *Declaration_Info,
    expression: *Expression,
) -> bool {
    if !generation.success || !info return false;
    snapshot := ifx expression
        then capture_expression_snapshot(generation, expression, track_identifier_owners = true)
        else null;
    if expression && (!generation.success || !snapshot) return false;
    if info.source_projection_root && info.source_projection_root != expression
        generation.parse.projection_replacements += 1;
    release_expression_snapshot(info.source_projection_snapshot);
    info.source_projection_root = expression;
    info.source_projection_snapshot = snapshot;
    info.source_preview = expression;
    return true;
}

source_projection_matches :: (
    generation: *Generator_State,
    info: *Declaration_Info,
    expression: *Expression,
) -> bool {
    if !info return false;
    if !expression return !info.source_projection_root && !info.source_projection_snapshot;
    if !info.source_projection_snapshot return false;
    return expression_snapshot_matches(generation, info.source_projection_snapshot, expression);
}

release_type_cast_targets :: (info: *Declaration_Info, allocator: Allocator) {
    target := info.type_cast_targets;
    info.type_cast_targets = null;
    while target {
        next := target.next;
        free(target, allocator);
        target = next;
    }
}

add_type_cast_target :: (
    generation: *Generator_State,
    info: *Declaration_Info,
    expression: *Expression,
    declaration: *Declaration,
    rendered_name: string,
    source_name: string = "",
    selected_type: *CType = null,
    source_context: C_Source_Context = .{},
) -> bool {
    target := New(Type_Cast_Target, allocator = generation.allocator);
    if !target {
        report_error(generation, "Bindings_Generator: could not allocate macro type-resolution metadata.");
        return false;
    }
    target.expression = expression;
    target.type = ifx selected_type then selected_type else ifx declaration then declaration.type else null;
    target.declaration = declaration;
    target.declaration_output_name = ifx declaration
        then copy_operation_string(generation, declaration.output_name)
        else "";
    target.rendered_name = copy_operation_string(generation, rendered_name);
    target.source_name = copy_operation_string(generation, source_name);
    if !generation.success {
        free(target, generation.allocator);
        return false;
    }
    target.source_context = source_context;
    target.next = info.type_cast_targets;
    info.type_cast_targets = target;
    return true;
}

find_type_cast_target :: (info: *Declaration_Info, expression: *Expression) -> *Type_Cast_Target {
    target := info.type_cast_targets;
    while target {
        if target.expression == expression return target;
        target = target.next;
    }
    return null;
}

release_expression_snapshot :: (snapshot: *Expression_Snapshot) {
    if !snapshot return;
    dispose_address_map(*snapshot.by_expression);
    array_free(snapshot.nodes);
    array_free(snapshot.children);
    free(snapshot, snapshot.by_expression.allocator);
}

capture_expression_snapshot :: (
    generation: *Generator_State,
    root: *Expression,
    track_identifier_owners := false,
) -> *Expression_Snapshot {
    if !generation.success || !root return null;
    snapshot := New(Expression_Snapshot, allocator = generation.allocator);
    if !snapshot {
        report_error(generation, "Bindings_Generator: could not allocate callback expression custody.");
        return null;
    }
    snapshot.nodes.allocator = generation.allocator;
    snapshot.children.allocator = generation.allocator;
    snapshot.by_expression.allocator = generation.allocator;
    snapshot.track_identifier_owners = track_identifier_owners;
    pending: [..] *Expression;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    // A literal root is the entire expression. Retain the same owned row
    // (including enum provenance) without graph traversal or child indexes.
    literal_root := root.kind == .LITERAL;
    if !literal_root array_add(*pending, root);
    while generation.success {
        expression := root;
        if !literal_root {
            if !pending.count break;
            expression = pending[pending.count - 1];
            pending.count -= 1;
            if !expression || map_contains(*seen, expression) continue;
            if !map_set(*seen, expression, expression) {
                report_error(generation, "Bindings_Generator: could not track callback expression custody.");
                break;
            }
        }
        row: Expression_Snapshot_Node;
        row.index = snapshot.nodes.count;
        row.expression = expression;
        row.kind = expression.kind;
        row.child_start = snapshot.children.count;
        if expression.kind == {
            case .LITERAL;
                literal := cast(*Literal) expression;
                row.literal_kind = literal.literal_kind;
                row.raw_value = copy_operation_string(generation, literal.raw_value);
                row.enum_type = literal.enum_type;
                row.enum_value = literal.enum_value;
                if literal.literal_kind == .ENUM && !literal.raw_value
                    && literal.enum_value
                {
                    row.enum_owner = enum_member_owner(literal.enum_value);
                    row.enum_value_output_name = copy_operation_string(
                        generation, literal.enum_value.output_name,
                    );
                    row.enum_value_flags = literal.enum_value.decl_flags;
                    if row.enum_owner {
                        row.enum_owner_output_name = copy_operation_string(
                            generation, row.enum_owner.output_name,
                        );
                        row.enum_owner_declaration_flags = row.enum_owner.decl_flags;
                        row.enum_owner_flags = row.enum_owner.flags;
                    }
                }
            case .IDENTIFIER;
                identifier := cast(*Identifier) expression;
                row.identifier_name = copy_operation_string(generation, identifier.name);
                row.identifier_declaration = identifier.declaration;
                if snapshot.track_identifier_owners && identifier.declaration {
                    row.identifier_declaration_output_name = copy_operation_string(generation, identifier.declaration.output_name);
                    row.identifier_declaration_flags = identifier.declaration.decl_flags;
                    row.identifier_declaration_kind = identifier.declaration.kind;
                    row.identifier_parent = identifier.declaration.parent;
                    if row.identifier_parent {
                        row.identifier_parent_kind = row.identifier_parent.kind;
                    }
                    if row.identifier_parent && row.identifier_parent.kind == .ENUM {
                        row.identifier_parent_output_name = copy_operation_string(generation, row.identifier_parent.output_name);
                        row.identifier_parent_flags = row.identifier_parent.decl_flags;
                        row.identifier_parent_enum_anonymous = (cast(*Enum) row.identifier_parent).flags & .IS_ANONYMOUS != 0;
                    }
                }
            case .PARENTHESES;
                child := (cast(*Parentheses) expression).inner;
                if !child return snapshot_capture_failure(generation, snapshot, "parenthesized callback syntax has a missing child");
                array_add(*snapshot.children, child);
            case .UNARY_OPERATOR;
                unary := cast(*Unary_Operator) expression;
                row.operation = copy_operation_string(generation, unary.operation);
                if !unary.operand return snapshot_capture_failure(generation, snapshot, "unary callback syntax has a missing child");
                array_add(*snapshot.children, unary.operand);
            case .BINARY_OPERATOR;
                binary := cast(*Binary_Operator) expression;
                row.operation = copy_operation_string(generation, binary.operation);
                if !binary.left || !binary.right return snapshot_capture_failure(generation, snapshot, "binary callback syntax has a missing child");
                array_add(*snapshot.children, binary.left);
                array_add(*snapshot.children, binary.right);
            case .TYPE_CAST;
                type_cast := cast(*Type_Cast) expression;
                row.type_name = copy_operation_string(generation, type_cast.type_name);
                if !type_cast.operand return snapshot_capture_failure(generation, snapshot, "cast callback syntax has a missing child");
                array_add(*snapshot.children, type_cast.operand);
            case .STRUCT_LITERAL;
                struct_literal := cast(*Struct_Literal) expression;
                row.struct_type = struct_literal.struct_type;
                for struct_literal.arguments {
                    if !it return snapshot_capture_failure(generation, snapshot, "compound callback syntax has a missing child");
                    array_add(*snapshot.children, it);
                }
        }
        if !generation.success {
            release_expression_snapshot(snapshot);
            return null;
        }
        row.child_count = snapshot.children.count - row.child_start;
        array_add(*snapshot.nodes, row);
        if literal_root return snapshot;
        for i: row.child_start..row.child_start + row.child_count - 1 {
            array_add(*pending, snapshot.children[i]);
        }
    }
    if !generation.success {
        release_expression_snapshot(snapshot);
        return null;
    }
    for * snapshot.nodes {
        row := it;
        if !map_set(*snapshot.by_expression, row.expression, row) {
            report_error(generation, "Bindings_Generator: could not index callback expression snapshot.");
            release_expression_snapshot(snapshot);
            return null;
        }
    }
    return snapshot;
}

snapshot_capture_failure :: (generation: *Generator_State, snapshot: *Expression_Snapshot, reason: string) -> *Expression_Snapshot {
    report_error(generation, "Bindings_Generator: %.", reason);
    release_expression_snapshot(snapshot);
    return null;
}

Expression_Comparison_Frame :: struct {
    expression: *Expression;
    snapshot_index: s64;
}

expression_child_count :: (expression: *Expression) -> s64 {
    if !expression return 0;
    if expression.kind == .PARENTHESES || expression.kind == .UNARY_OPERATOR
        || expression.kind == .TYPE_CAST return 1;
    if expression.kind == .BINARY_OPERATOR return 2;
    if expression.kind == .STRUCT_LITERAL return (cast(*Struct_Literal) expression).arguments.count;
    return 0;
}

expression_child_at :: (expression: *Expression, index: s64) -> *Expression {
    if expression.kind == .PARENTHESES return (cast(*Parentheses) expression).inner;
    if expression.kind == .UNARY_OPERATOR return (cast(*Unary_Operator) expression).operand;
    if expression.kind == .TYPE_CAST return (cast(*Type_Cast) expression).operand;
    if expression.kind == .BINARY_OPERATOR {
        binary := cast(*Binary_Operator) expression;
        return ifx index == 0 then binary.left else binary.right;
    }
    if expression.kind == .STRUCT_LITERAL
        return (cast(*Struct_Literal) expression).arguments[index];
    return null;
}

expression_snapshot_matches :: (generation: *Generator_State, snapshot: *Expression_Snapshot, root: *Expression) -> bool {
    if !snapshot || !root || !snapshot.nodes.count return false;
    pending: [..] Expression_Comparison_Frame;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    visited: [..] Expression_Comparison_Frame;
    visited.allocator = generation.allocator;
    defer array_free(visited);
    literal_root := root.kind == .LITERAL;
    if !literal_root array_add(*pending, .{root, 0});
    while generation.success {
        frame := Expression_Comparison_Frame.{root, 0};
        if !literal_root {
            if !pending.count break;
            frame = pending[pending.count - 1];
            pending.count -= 1;
            seen_pair := false;
            for visited if it.expression == frame.expression && it.snapshot_index == frame.snapshot_index {
                seen_pair = true;
                break;
            }
            if seen_pair continue;
            array_add(*visited, frame);
        }
        if frame.snapshot_index < 0 || frame.snapshot_index >= snapshot.nodes.count return false;
        snapshot_value := *snapshot.nodes[frame.snapshot_index];
        expression := frame.expression;
        if !expression || snapshot_value.index != frame.snapshot_index
            || snapshot_value.kind != expression.kind
        {
            return false;
        }
        if expression.kind == {
            case .LITERAL;
                literal := cast(*Literal) expression;
                if snapshot_value.literal_kind != literal.literal_kind
                    || snapshot_value.raw_value != literal.raw_value
                    || snapshot_value.enum_type != literal.enum_type
                    || snapshot_value.enum_value != literal.enum_value return false;
                if literal.literal_kind == .ENUM && !literal.raw_value {
                    owner := enum_member_owner(literal.enum_value);
                    if owner != snapshot_value.enum_owner return false;
                    if owner && (literal.enum_value.output_name
                            != snapshot_value.enum_value_output_name
                        || literal.enum_value.decl_flags
                            != snapshot_value.enum_value_flags
                        || owner.output_name != snapshot_value.enum_owner_output_name
                        || owner.decl_flags
                            != snapshot_value.enum_owner_declaration_flags
                        || owner.flags != snapshot_value.enum_owner_flags)
                    {
                        return false;
                    }
                }
            case .IDENTIFIER;
                identifier := cast(*Identifier) expression;
                if snapshot_value.identifier_name != identifier.name
                    || (snapshot.track_identifier_owners
                        && snapshot_value.identifier_declaration != identifier.declaration)
                {
                    return false;
                }
                if snapshot.track_identifier_owners && identifier.declaration {
                    if identifier.declaration.output_name != snapshot_value.identifier_declaration_output_name
                        || identifier.declaration.decl_flags != snapshot_value.identifier_declaration_flags
                        || identifier.declaration.kind != snapshot_value.identifier_declaration_kind
                        || identifier.declaration.parent != snapshot_value.identifier_parent
                    {
                        return false;
                    }
                    if snapshot_value.identifier_parent
                        && snapshot_value.identifier_parent.kind != snapshot_value.identifier_parent_kind
                    {
                        return false;
                    }
                    if snapshot_value.identifier_parent && snapshot_value.identifier_parent_kind == .ENUM
                        && (snapshot_value.identifier_parent.output_name != snapshot_value.identifier_parent_output_name
                            || snapshot_value.identifier_parent.decl_flags != snapshot_value.identifier_parent_flags
                            || ((cast(*Enum) snapshot_value.identifier_parent).flags & .IS_ANONYMOUS != 0)
                                != snapshot_value.identifier_parent_enum_anonymous)
                    {
                        return false;
                    }
                }
            case .UNARY_OPERATOR;
                if snapshot_value.operation != (cast(*Unary_Operator) expression).operation return false;
            case .BINARY_OPERATOR;
                if snapshot_value.operation != (cast(*Binary_Operator) expression).operation return false;
            case .TYPE_CAST;
                if snapshot_value.type_name != (cast(*Type_Cast) expression).type_name return false;
            case .STRUCT_LITERAL;
                if snapshot_value.struct_type != (cast(*Struct_Literal) expression).struct_type return false;
        }
        if literal_root return true;
        child_count := expression_child_count(expression);
        if child_count != snapshot_value.child_count return false;
        for index: 0..child_count - 1 {
            child := expression_child_at(expression, index);
            snapshot_child := snapshot.children[snapshot_value.child_start + index];
            if !child || !snapshot_child return false;
            child_snapshot_pointer, found := map_find(*snapshot.by_expression, snapshot_child);
            if !found || !child_snapshot_pointer return false;
            child_snapshot := cast(*Expression_Snapshot_Node) child_snapshot_pointer;
            array_add(*pending, .{child, child_snapshot.index});
        }
    }
    return generation.success;
}

external_definition_value :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    declaration: *Declaration,
    source_context: C_Source_Context = .{},
) -> C_Integer_Result {
    if declaration.kind == .MACRO_DEFINITION
        return evaluate_c_macro_integer(
            generation, declaration, bindings, source_context,
        );
    if declaration.parent && declaration.parent.kind == .ENUM {
        info := info_of(generation, declaration);
        if !info return .{status = .INVALID};
        if info.source_macro_owner {
            if source_projection_matches(generation, info, declaration.expression) {
                value := evaluate_c_macro_integer(
                    generation, info.source_macro_owner, bindings, source_context,
                );
                if value.status == .VALUE value.source_declaration = declaration;
                return value;
            }
            expected := ifx info.enum_source_type.width then *info.enum_source_type else null;
            value := prepare_authored_scalar_value(
                generation, declaration, bindings, expected,
            );
            if value.status == .VALUE value.source_declaration = declaration;
            return value;
        }
        if info.has_source_input && !is_null_cursor(info.source_initializer_cursor) {
            if !source_projection_matches(generation, info, declaration.expression) {
                expected := ifx info.enum_source_type.width then *info.enum_source_type else null;
                value := prepare_authored_scalar_value(
                    generation, declaration, bindings, expected,
                );
                if value.status == .VALUE value.source_declaration = declaration;
                return value;
            }
            value := evaluate_c_source_initializer(generation, declaration, bindings);
            if !generation.success || value.status != .VALUE return value;
            value = c_convert_source_initializer(
                generation, bindings, declaration,
                info.source_initializer_cursor, value, info.source_context,
            );
            if value.status == .VALUE value.source_declaration = declaration;
            return value;
        }
        if info.has_enum_constant {
            return .{.VALUE, info.enum_constant, source_declaration = declaration};
        }
    }
    return .{.NOT_INTEGER, reason = "external declaration is not a C scalar constant"};
}

c_enum_external_signature :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    enum_type: *Enum,
    source_context: C_Source_Context = .{},
) -> string {
    if !enum_type return "";
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    print_to_builder(
        *builder,
        "E%:%:%:%:%:%;",
        enum_type.name.count,
        enum_type.name,
        enum_type.output_name,
        enum_type.flags,
        ifx enum_type.type then enum_type.type.size else -1,
        ifx enum_type.type then enum_type.type.number_flags else 0,
    );
    for member: enum_type.enumerates {
        info := info_of(generation, member);
        if !info {
            report_error(generation, "Bindings_Generator: external enum % has a member without retained meaning.", enum_type.name);
            return "";
        }
        print_to_builder(
            *builder, "M%:%:%:%:%;",
            member.name.count,
            member.name,
            member.output_name,
            member.decl_flags,
            info.has_enum_constant,
        );
        if info.has_enum_constant {
            value := external_definition_value(
                generation, bindings, member, source_context,
            );
            if value.status == .VALUE {
                c_append_scalar_signature(generation, *builder, value);
            } else {
                print_to_builder(*builder, "R%:%;", value.status, value.reason.count);
                append(*builder, value.reason);
            }
        }
    }
    if !generation.success || builder.failed return "";
    return operation_builder_string(generation, *builder);
}

capture_expression_snapshot_identifier_owners :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    snapshot: *Expression_Snapshot,
) -> bool {
    if !generation.success || !snapshot return generation.success;
    for *snapshot.nodes {
        node := it;
        if node.kind != .IDENTIFIER continue;
        selected := current_bindings_select_identifier(
            bindings, cast(*Identifier) node.expression,
        );
        if selected.status == .ALLOCATION_FAILED {
            report_error(generation, selected.cause);
            return false;
        }
        if selected.status != .FOUND || !selected.declaration {
            report_error(
                generation,
                "Bindings_Generator: callback expression identifier % has no selected external declaration.",
                node.identifier_name,
            );
            return false;
        }
        node.identifier_selected_declaration = selected.declaration;
    }
    return generation.success;
}

capture_external_definitions :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    root: *Expression,
    snapshot: *Prepared_Function_Emission,
    expression_snapshot: *Expression_Snapshot,
    source_context: C_Source_Context,
) -> s64, s64, bool {
    start, count: s64;
    start = snapshot.external_definitions.count;
    if expression_snapshot
        && !capture_expression_snapshot_identifier_owners(
            generation, bindings, expression_snapshot,
        )
    {
        return start, 0, false;
    }
    pending: [..] *Expression;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen_expressions: Address_Map;
    seen_expressions.allocator = generation.allocator;
    defer dispose_address_map(*seen_expressions);
    seen_declarations: Address_Map;
    seen_declarations.allocator = generation.allocator;
    defer dispose_address_map(*seen_declarations);
    if root array_add(*pending, root);
    while pending.count && generation.success {
        expression := pending[pending.count - 1];
        pending.count -= 1;
        if !expression || map_contains(*seen_expressions, expression) continue;
        if !map_set(*seen_expressions, expression, expression) {
            report_error(generation, "Bindings_Generator: could not track external expression references.");
            return start, 0, false;
        }
        if expression.kind == .IDENTIFIER {
            selected := current_bindings_select_identifier(
                bindings, cast(*Identifier) expression,
            );
            if selected.status == .ALLOCATION_FAILED {
                report_error(generation, selected.cause);
                return start, 0, false;
            }
            if selected.status != .FOUND {
                report_error(
                    generation,
                    "Bindings_Generator: captured expression has no selected external declaration for %.",
                    (cast(*Identifier) expression).name,
                );
                return start, 0, false;
            }
            declaration := selected.declaration;
            if !map_contains(*seen_declarations, declaration) {
                if !map_set(*seen_declarations, declaration, declaration) {
                    report_error(generation, "Bindings_Generator: could not track external declarations.");
                    return start, 0, false;
                }
                parent := declaration.parent;
                row: Function_Emission_External;
                row.declaration = declaration;
                row.source_context = source_context;
                row.name = copy_operation_string(generation, declaration.name);
                row.output_name = copy_operation_string(generation, declaration.output_name);
                row.kind = declaration.kind;
                row.flags = declaration.decl_flags;
                row.parent = parent;
                row.parent_kind = ifx parent then parent.kind else .UNINITIALIZED;
                row.parent_name = ifx parent then copy_operation_string(generation, parent.name) else "";
                row.parent_output_name = ifx parent
                    then copy_operation_string(generation, parent.output_name) else "";
                row.parent_flags = ifx parent then parent.decl_flags else cast(Declaration_Flags) 0;
                if parent && parent.kind == .ENUM
                    row.parent_enum_anonymous
                        = (cast(*Enum) parent).flags & .IS_ANONYMOUS != 0;
                if declaration.type {
                    row.type_form = capture_emitted_c_type_product(
                        generation, declaration.type,
                    );
                    if !generation.success || !row.type_form
                        return start, 0, false;
                }
                if parent && parent.kind == .ENUM {
                    row.enum_signature = c_enum_external_signature(
                        generation,
                        bindings,
                        cast(*Enum) parent,
                        source_context,
                    );
                    if !generation.success || !row.enum_signature return start, 0, false;
                }
                row.has_expression = declaration.expression != null;
                value := external_definition_value(
                    generation, bindings, declaration, source_context,
                );
                if value.status == .VALUE {
                    row.has_scalar = true;
                    row.scalar = value;
                } else if row.has_expression {
                    row.expression_snapshot = capture_expression_snapshot(
                        generation,
                        declaration.expression,
                        track_identifier_owners = true,
                    );
                    if !row.expression_snapshot return start, 0, false;
                    if !capture_expression_snapshot_identifier_owners(
                        generation, bindings, row.expression_snapshot,
                    ) return start, 0, false;
                }
                if !generation.success {
                    release_expression_snapshot(row.expression_snapshot);
                    return start, 0, false;
                }
                array_add(*snapshot.external_definitions, row);
                if !row.has_scalar && row.has_expression
                {
                    array_add(*pending, declaration.expression);
                }
            }
            if expression_snapshot {
                node_pointer, found := map_find(
                    *expression_snapshot.by_expression, expression,
                );
                if found && node_pointer {
                    node := cast(*Expression_Snapshot_Node) node_pointer;
                    if node.kind == .IDENTIFIER
                        && node.identifier_selected_declaration
                            != declaration
                    {
                        report_error(
                            generation,
                            "Bindings_Generator: callback expression owner selection changed during capture.",
                        );
                        return start, 0, false;
                    }
                }
            }
        }
        child_count := expression_child_count(expression);
        for child_index: 0..child_count - 1 {
            child := expression_child_at(expression, child_index);
            if !child {
                report_error(generation, "Bindings_Generator: captured expression has a missing child.");
                return start, 0, false;
            }
            array_add(*pending, child);
        }
    }
    if !generation.success return start, 0, false;
    count = snapshot.external_definitions.count - start;
    return start, count, true;
}

capture_callback_type_casts :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    root: *Expression,
    source_context: C_Source_Context,
    snapshot: *Prepared_Function_Emission,
) -> bool {
    if !generation.success || !root return generation.success;
    pending: [..] *Expression;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    array_add(*pending, root);
    while pending.count {
        expression := pending[pending.count - 1];
        pending.count -= 1;
        if !expression || map_contains(*seen, expression) continue;
        if !map_set(*seen, expression, expression) {
            report_error(generation, "Bindings_Generator: could not track callback cast targets.");
            return false;
        }
        if expression.kind == .TYPE_CAST {
            type_cast := cast(*Type_Cast) expression;
            selected := resolve_c_cast_target(
                generation, bindings, type_cast.type_name,
                source_context.lookup_scope, false, require_owner = true,
            );
            if selected.status == .ALLOCATION_FAILED {
                report_error(generation, selected.cause);
                return false;
            }
            if selected.status == .AMBIGUOUS {
                report_error(
                    generation,
                    "Bindings_Generator: selected C cast target % has multiple source owners.",
                    type_cast.type_name,
                );
                return false;
            }
            row: Function_Type_Owner_Snapshot;
            row.declaration = selected.declaration;
            row.expression = expression;
            row.source_owner = selected.source_owner;
            row.status = selected.status;
            row.source_name = copy_operation_string(
                generation, type_cast.type_name,
            );
            row.rendered_name = copy_operation_string(
                generation, selected.rendered_name,
            );
            row.source_context = source_context;
            if selected.declaration {
                row.parent = selected.declaration.parent;
            }
            if selected.status == .FOUND && selected.type {
                row.type_form = capture_emitted_c_type_product(
                    generation, selected.type,
                );
                if !generation.success || !row.type_form return false;
            }
            if !generation.success return false;
            array_add(*snapshot.type_owners, row);
        }
        child_count := expression_child_count(expression);
        for child_index: 0..child_count - 1 {
            child := expression_child_at(expression, child_index);
            if !child {
                report_error(generation, "Bindings_Generator: selected default contains a missing expression child.");
                return false;
            }
            array_add(*pending, child);
        }
    }
    return generation.success;
}

collect_callback_expression_owners :: (
    generation: *Generator_State,
    root: *Expression,
    roots: *[..] *Declaration,
) -> bool {
    if !generation.success || !root return generation.success;
    pending: [..] *Expression;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    seen_declarations: Address_Map;
    seen_declarations.allocator = generation.allocator;
    defer dispose_address_map(*seen_declarations);
    array_add(*pending, root);
    while pending.count {
        expression := pending[pending.count - 1];
        pending.count -= 1;
        if !expression || map_contains(*seen, expression) continue;
        if !map_set(*seen, expression, expression) {
            report_error(generation, "Bindings_Generator: could not track callback expression owners.");
            return false;
        }
        if expression.kind == .IDENTIFIER {
            declaration := (cast(*Identifier) expression).declaration;
            if declaration {
                array_add(roots, declaration);
                if declaration.type
                    && !collect_callback_type_owners(
                        generation, declaration.type, roots,
                        .VALUE_EXPRESSION,
                    ) return false;
                if declaration.expression
                    && !map_contains(*seen_declarations, declaration)
                {
                    if !map_set(
                        *seen_declarations, declaration, declaration,
                    ) {
                        report_error(generation, "Bindings_Generator: could not track selected declaration expressions.");
                        return false;
                    }
                    array_add(*pending, declaration.expression);
                }
            }
        } else if expression.kind == .STRUCT_LITERAL {
            type := (cast(*Struct_Literal) expression).struct_type;
            if type && type.type_of_typedef
                array_add(roots, cast(*Declaration) type.type_of_typedef);
            else if type && type.type_of_struct
                array_add(roots, cast(*Declaration) type.type_of_struct);
            if type && !collect_callback_type_owners(
                generation, type, roots, .VALUE_EXPRESSION,
            )
                return false;
        }
        child_count := expression_child_count(expression);
        for child_index: 0..child_count - 1 {
            child := expression_child_at(expression, child_index);
            if !child {
                report_error(generation, "Bindings_Generator: selected callback expression has a missing child.");
                return false;
            }
            array_add(*pending, child);
        }
    }
    return generation.success;
}

admit_function_emission_use :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    function: *Function,
    mode: Arg_Print_Mode,
    arguments: [] *Declaration,
    selected_use_index: Function_Emission_Use_Index,
    selectors: *Selector_Batch,
) -> bool {
    snapshot := selected_use_index.owner;
    if !snapshot || selected_use_index.value < 0
        || selected_use_index.value >= snapshot.function_uses.count
    {
        report_error(generation, "Bindings_Generator: selected function use has no owning emission payload.");
        return false;
    }
    selected_use := snapshot.function_uses[selected_use_index.value];
    if snapshot.function != function || selected_use.mode != mode {
        report_error(generation, "Bindings_Generator: captured function use does not match its selected callback.");
        return false;
    }
    use_arguments := function_emission_arguments(generation, selected_use_index);
    if !generation.success return false;
    if use_arguments.count != arguments.count {
        report_error(generation, "Bindings_Generator: captured function argument count changed before preparation.");
        return false;
    }
    // Only admission can share pointee layouts; capture needs exactly this
    // signature's by-value bodies. Recheck after settlement: admissions and
    // defaults retire the global view, and even an unplaced enum can change
    // the source identities consulted by layout. Each use keeps its lookup.
    records: *Prepared_C_Record_Builder;
    if selectors && selectors.layouts.generation && selectors.globals.globals_settled
        && signature_sources_match(selectors.layout_sources, *generation.parse)
        records = *selectors.layouts;
    if !require_function_emission_types(
        generation, bindings, function, selected_use, use_arguments, records,
    ) return false;
    if mode == .FOREIGN_DECLARATION {
        library_name := library_identifier(
            generation, cast(*Declaration) function,
        );
        if !generation.success return false;
        if selected_use.library_identifier != library_name {
            report_error(
                generation,
                "Bindings_Generator: foreign library identity changed after its argument callback selected a use.",
            );
            return false;
        }
    }
    for argument, argument_index: arguments {
        captured_argument := use_arguments[argument_index];
        if captured_argument.declaration != argument {
            report_error(generation, "Bindings_Generator: callback-selected argument order changed before preparation.");
            return false;
        }
        if mode == .FOREIGN_DECLARATION && captured_argument.expression {
            if !captured_argument.expression_snapshot {
                report_error(
                    generation,
                    "Bindings_Generator: selected default % has no callback-time expression snapshot.",
                    captured_argument.name,
                );
                return false;
            }
        }
    }
    return generation.success;
}

validate_captured_function_use :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    function: *Function,
    snapshot: *Prepared_Function_Emission,
    use_index: s64,
    records: *Prepared_C_Record_Builder = null,
) -> bool {
    if use_index < 0 || use_index >= snapshot.function_uses.count {
        report_error(generation, "Bindings_Generator: captured function-use index is invalid.");
        return false;
    }
    use := snapshot.function_uses[use_index];
    if !function || !function.type || !function.type.type_of_function {
        report_error(generation, "Bindings_Generator: a captured function no longer has a callable signature.");
        return false;
    }
    if function.name != use.function_name
        || function.output_name != use.output_name
        || (use.mode == .FOREIGN_DECLARATION
            && function.foreign_name != use.foreign_name)
        || function_emission_decl_flags(function, use.mode) != use.decl_flags
    {
        report_error(
            generation,
            "Bindings_Generator: a later callback changed the selected function meaning for %.",
            use.function_name,
        );
        return false;
    }
    current_has_unsupported_callable_form := false;
    if function.type.unsupported_spelling
        current_has_unsupported_callable_form = true;
    if current_has_unsupported_callable_form
        != use.has_unsupported_callable_form
    {
        report_error(
            generation,
            "Bindings_Generator: a later callback changed the selected callable form for %.",
            use.function_name,
        );
        return false;
    }
    procedure_type := function.type.type_of_function;
    if use.mode == .FOREIGN_DECLARATION
        && library_identifier(generation, cast(*Declaration) function)
            != use.library_identifier
    {
        report_error(
            generation,
            "Bindings_Generator: a later callback changed the foreign library identity used by %.",
            use.function_name,
        );
        return false;
    }

    captured_arguments := function_emission_arguments(
        generation, Function_Emission_Use_Index.{snapshot, use_index},
    );
    if !generation.success return false;
    current_arguments: [..] Function_Emission_Argument;
    current_arguments.allocator = generation.allocator;
    defer array_free(current_arguments);
    for captured_argument, index: captured_arguments {
        declaration := captured_argument.declaration;
        if !declaration {
            report_error(generation, "Bindings_Generator: a selected function argument lost its declaration.");
            return false;
        }
        current_argument: Function_Emission_Argument;
        current_argument.declaration = declaration;
        current_argument.name = declaration.name;
        current_argument.output_name = declaration.output_name;
        array_add(*current_arguments, current_argument);
        if use.mode == .INNER_WRAPPER_CALL
            && function_emission_argument_name(
                generation, current_argument.name,
                current_argument.output_name, index,
            ) != function_emission_argument_name(
                generation, captured_argument.name,
                captured_argument.output_name, index,
            )
        {
            report_error(
                generation,
                "Bindings_Generator: a later callback changed a printed argument name for %.",
                use.function_name,
            );
            return false;
        }
    }

    if use.mode != .INNER_WRAPPER_CALL {
        current_form := capture_function_emission_type_form(
            generation, procedure_type, use.mode, current_arguments,
        );
        if !generation.success return false;
        if !use.function_type_form || !current_form
            || !emitted_c_type_products_match(
                use.function_type_form, current_form, generation.allocator,
            )
        {
            report_error(
                generation,
                "Bindings_Generator: a later callback changed a selected argument or type product for %.",
                use.function_name,
            );
            return false;
        }
        current_use := use;
        current_use.function_type_form = current_form;
        if !require_function_emission_types(
            generation, bindings, function, current_use, current_arguments, records,
        ) return false;
        if use.mode == .FOREIGN_DECLARATION {
            printf_wrapper := function_emission_printf_wrapper(
                generation, procedure_type.flags, current_arguments,
                function_emission_decl_flags(function, use.mode),
            );
            if !generation.success return false;
            if printf_wrapper != use.printf_wrapper {
                report_error(
                    generation,
                    "Bindings_Generator: a later callback changed printf-wrapper selection for %.",
                    use.function_name,
                );
                return false;
            }
        }
    }
    return generation.success;
}

validate_captured_function_casts :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    function: *Function,
    snapshot: *Prepared_Function_Emission,
) -> bool {
    for captured: snapshot.type_owners {
        selected := resolve_c_cast_target(
            generation, bindings, captured.source_name,
            captured.source_context.lookup_scope, false, require_owner = true,
        );
        if selected.status == .ALLOCATION_FAILED {
            report_error(generation, selected.cause);
            return false;
        }
        if selected.status != .FOUND || !selected.type {
            report_error(
                generation,
                "Bindings_Generator: captured default cast target % is no longer emitted.",
                captured.source_name,
            );
            return false;
        }
        if captured.source_owner && selected.source_owner != captured.source_owner {
            report_error(
                generation,
                "Bindings_Generator: a later callback changed the source owner of cast target %.",
                captured.source_name,
            );
            return false;
        }
        if captured.status != .FOUND
            && ((captured.declaration
                    && selected.declaration != captured.declaration)
                || (!captured.declaration && !captured.source_owner
                    && selected.declaration))
        {
            report_error(
                generation,
                "Bindings_Generator: cast target % acquired a new declaration after callback selection.",
                captured.source_name,
            );
            return false;
        }
        if captured.status == .FOUND {
            current_form := capture_emitted_c_type_product(generation, selected.type);
            if !generation.success return false;
            if selected.declaration != captured.declaration
                || selected.rendered_name != captured.rendered_name
                || !captured.type_form
                || !emitted_c_type_products_match(
                    captured.type_form, current_form, generation.allocator,
                )
            {
                report_error(
                    generation,
                    "Bindings_Generator: a later callback changed the selected meaning of cast target %.",
                    captured.source_name,
                );
                return false;
            }
        }
        if !require_c_type(
            generation, bindings, selected.type, .VALUE_EXPRESSION,
            cast(*Declaration) function,
        ) return false;
    }
    return generation.success;
}

validate_captured_function_defaults :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    function_name: string,
    snapshot: *Prepared_Function_Emission,
    arguments: [] Function_Emission_Argument,
) -> bool {
    for argument: arguments {
        declaration := argument.declaration;
        if !declaration {
            report_error(generation, "Bindings_Generator: a captured default has no formal declaration.");
            return false;
        }
        if !argument.expression_snapshot && (argument.expression || declaration.expression)
            || (argument.expression_snapshot
                && !expression_snapshot_matches(
                    generation, argument.expression_snapshot,
                    declaration.expression,
                ))
        {
            report_error(
                generation,
                "Bindings_Generator: a later callback invalidated captured default text for %.",
                function_name,
            );
            return false;
        }
        if argument.expression_snapshot
            && !validate_expression_snapshot_identifier_owners(
                generation, bindings, argument.expression_snapshot,
                function_name,
            )
        {
            return false;
        }
        if argument.external_start < 0 || argument.external_count < 0
            || argument.external_start > snapshot.external_definitions.count
            || argument.external_count
                > snapshot.external_definitions.count - argument.external_start
        {
            report_error(
                generation,
                "Bindings_Generator: captured external-definition range is invalid for %.",
                function_name,
            );
            return false;
        }
        if argument.external_count {
            for index: argument.external_start..argument.external_start
                + argument.external_count - 1
            {
                external := snapshot.external_definitions[index];
                declaration := external.declaration;
                if !declaration
                    || declaration.name != external.name
                    || declaration.output_name != external.output_name
                    || declaration.kind != external.kind
                    || declaration.decl_flags != external.flags
                    || declaration.parent != external.parent
                    || (external.parent
                        && (external.parent.kind != external.parent_kind
                            || external.parent.name != external.parent_name
                            || external.parent.output_name != external.parent_output_name
                            || external.parent.decl_flags != external.parent_flags
                            || (external.parent_kind == .ENUM
                                && ((cast(*Enum) external.parent).flags
                                    & .IS_ANONYMOUS != 0)
                                    != external.parent_enum_anonymous)))
                {
                    report_error(
                        generation,
                        "Bindings_Generator: a later callback changed an external definition used by %.",
                        function_name,
                    );
                    return false;
                }
                if (external.type_form != null) != (declaration.type != null) {
                    report_error(
                        generation,
                        "Bindings_Generator: a later callback changed an external definition's type for %.",
                        function_name,
                    );
                    return false;
                }
                if external.type_form {
                    current_type_form := capture_emitted_c_type_product(
                        generation, declaration.type,
                    );
                    if !generation.success return false;
                    if !emitted_c_type_products_match(
                        external.type_form, current_type_form,
                        generation.allocator,
                    ) {
                        report_error(
                            generation,
                            "Bindings_Generator: a later callback changed an external type used by %.",
                            function_name,
                        );
                        return false;
                    }
                }
                if external.enum_signature {
                    current_enum_signature := c_enum_external_signature(
                        generation, bindings, cast(*Enum) external.parent,
                        external.source_context,
                    );
                    if !generation.success return false;
                    if current_enum_signature != external.enum_signature {
                        report_error(
                            generation,
                            "Bindings_Generator: a later callback changed an enum definition used by %.",
                            function_name,
                        );
                        return false;
                    }
                }
                if external.has_scalar {
                    if external.type_form && !require_c_type(
                        generation, bindings, declaration.type,
                        .VALUE_EXPRESSION, declaration,
                    ) return false;
                    current_value := external_definition_value(
                        generation, bindings, declaration,
                        external.source_context,
                    );
                    if !generation.success return false;
                    if current_value.status != .VALUE
                        || !c_source_value_matches(
                            generation, external.scalar, current_value,
                        )
                    {
                        report_error(
                            generation,
                            "Bindings_Generator: a later callback changed the prepared meaning of an external definition used by %.",
                            function_name,
                        );
                        return false;
                    }
                } else if external.has_expression
                    && !expression_snapshot_matches(
                        generation, external.expression_snapshot,
                        declaration.expression,
                    )
                {
                    report_error(
                        generation,
                        "Bindings_Generator: a later callback changed an opaque external definition used by %.",
                        function_name,
                    );
                    return false;
                }
                if external.expression_snapshot
                    && !validate_expression_snapshot_identifier_owners(
                        generation, bindings, external.expression_snapshot,
                        function_name,
                    )
                {
                    return false;
                }
            }
        }
        if argument.has_source_value || argument.has_source_constructor {
            current_info := info_of(generation, declaration);
            if !current_info || !current_info.has_source_input
                || is_null_cursor(current_info.source_initializer_cursor)
                || !source_projection_matches(
                    generation, current_info, declaration.expression,
                )
            {
                report_error(
                    generation,
                    "Bindings_Generator: a later callback changed the captured C default source for %.",
                    function_name,
                );
                return false;
            }
            if argument.has_source_constructor {
                signature: string;
                projection, reason := cpp_constructor_projection(generation, bindings, declaration, current_info, *signature);
                if !projection || signature != argument.source_signature
                    || !expression_snapshot_matches(generation, argument.expression_snapshot, projection)
                {
                    report_error(generation, "Bindings_Generator: captured C++ default for % changed: %.", function_name,
                        ifx reason then reason else "the argument source or value no longer matches");
                    return false;
                }
                continue;
            }
            current_value := evaluate_c_source_initializer(
                generation, declaration, bindings,
            );
            if !generation.success return false;
            if current_value.status != .VALUE {
                report_error(
                    generation,
                    "Bindings_Generator: captured C default for % is no longer valid: %.",
                    function_name, current_value.reason,
                );
                return false;
            }
            current_value = c_convert_source_initializer(
                generation, bindings, declaration,
                current_info.source_initializer_cursor, current_value,
                current_info.source_context,
            );
            if !generation.success return false;
            current_owner := c_source_value_type_owner(current_value);
            current_owner_name := ifx current_owner then current_owner.output_name else "";
            if current_value.status != .VALUE
                || !c_source_value_matches(
                    generation, argument.source_value, current_value,
                )
                || argument.source_signature != current_value.source_signature
                || argument.source_type_owner_name != current_owner_name
            {
                report_error(
                    generation,
                    "Bindings_Generator: a later callback changed the captured C default meaning for %.",
                    function_name,
                );
                return false;
            }
        }
    }
    return generation.success;
}

Callback_Type_Owner_Frame :: struct {
    type: *CType;
    use: C_Type_Use;
}

Callback_Type_Owner_Seen :: struct {
    uses: u16;
}

validate_expression_snapshot_identifier_owners :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    snapshot: *Expression_Snapshot,
    function_name: string,
) -> bool {
    if !snapshot return true;
    for snapshot.nodes {
        node := it;
        if node.kind != .IDENTIFIER continue;
        selected := current_bindings_select_identifier(
            bindings, cast(*Identifier) node.expression,
        );
        if selected.status == .ALLOCATION_FAILED {
            report_error(generation, selected.cause);
            return false;
        }
        if selected.status != .FOUND
            || selected.declaration != node.identifier_selected_declaration
        {
            report_error(
                generation,
                "Bindings_Generator: a later callback changed an identifier owner used by %.",
                function_name,
            );
            return false;
        }
    }
    return generation.success;
}

collect_callback_type_owners :: (
    generation: *Generator_State,
    root: *CType,
    roots: *[..] *Declaration,
    use: C_Type_Use,
) -> bool {
    if !generation.success || !root return generation.success;
    pending: [..] Callback_Type_Owner_Frame;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    seen_owners: [..] *Callback_Type_Owner_Seen;
    seen_owners.allocator = generation.allocator;
    defer {
        for seen_owners free(it, generation.allocator);
        array_free(seen_owners);
        dispose_address_map(*seen);
    }
    array_add(*pending, .{root, use});
    while pending.count {
        frame := pending[pending.count - 1];
        pending.count -= 1;
        type := frame.type;
        if !type continue;
        bucket := cast(*Callback_Type_Owner_Seen) map_find(*seen, type);
        if !bucket {
            bucket = New(
                Callback_Type_Owner_Seen, allocator = generation.allocator,
            );
            if !bucket {
                report_error(generation, "Bindings_Generator: could not allocate callback type-owner visit state.");
                return false;
            }
            if !map_set(*seen, type, bucket) {
                free(bucket, generation.allocator);
                report_error(generation, "Bindings_Generator: could not index callback type-owner visit state.");
                return false;
            }
            array_add(*seen_owners, bucket);
        }
        use_mask := cast(u16) (cast(u16) 1 << cast(u16) frame.use);
        if bucket.uses & use_mask continue;
        bucket.uses |= use_mask;

        if type.type_of_typedef {
            if frame.use != .OBJECT_POINTEE
                array_add(roots, cast(*Declaration) type.type_of_typedef);
            if type.type_of_typedef.type
                && frame.use != .OBJECT_POINTEE
            {
                array_add(*pending, .{
                    type.type_of_typedef.type, frame.use,
                });
            }
            continue;
        }
        if type.type_of_struct {
            if frame.use == .OBJECT_POINTEE continue;
            array_add(roots, cast(*Declaration) type.type_of_struct);
            for type.type_of_struct.declarations if it.type
                array_add(*pending, .{it.type, .OBJECT_STORAGE});
            continue;
        }
        if type.type_of_enum {
            if frame.use == .OBJECT_POINTEE continue;
            array_add(roots, cast(*Declaration) type.type_of_enum);
            if type.type_of_enum.type
                array_add(*pending, .{
                    type.type_of_enum.type, .TYPE_DECLARATION,
                });
            continue;
        }
        if type.pointer_to {
            pointee_use := C_Type_Use.OBJECT_POINTEE;
            if dependency_type_contains_callable(generation, type.pointer_to)
                pointee_use = .CALLABLE;
            if !generation.success return false;
            array_add(*pending, .{type.pointer_to, pointee_use});
            continue;
        }
        if type.array_element_type {
            array_add(*pending, .{
                type.array_element_type, .OBJECT_STORAGE,
            });
            continue;
        }
        if type.type_of_function {
            if type.type_of_function.return_type
                array_add(*pending, .{
                    type.type_of_function.return_type, .C_RESULT,
                });
            for type.type_of_function.arguments
                if it && it.type array_add(*pending, .{it.type, .C_PARAMETER});
        }
    }
    return generation.success;
}

validate_captured_function_uses :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    may_reenter := true,
) -> bool {
    if !validate_printed_default_types(generation, bindings) return false;
    // Admission may need the same pointee layout in many functions. Share
    // only within a callback-free pass. Keep capture per signature: whether
    // a record body belongs to its product depends on its by-value uses.
    layouts: Prepared_C_Record_Builder;
    records: *Prepared_C_Record_Builder;
    if !may_reenter {
        if !initialize_prepared_c_record_builder(*layouts, generation) return false;
        records = *layouts;
    }
    defer if records dispose_prepared_c_record_builder(records);
    for generation.info.keys {
        if !it continue;
        info := cast(*Declaration_Info) generation.info.values[it_index];
        snapshot := info.prepared_function_emission;
        if info.function_emission_state != .READY || !snapshot continue;
        function := snapshot.function;
        if !function || !snapshot.function_uses.count {
            report_error(generation, "Bindings_Generator: a ready function has no selected-use record.");
            return false;
        }
        for use_index: 0..snapshot.function_uses.count - 1 {
            if !validate_captured_function_use(
                generation, bindings, function, snapshot, use_index, records,
            ) return false;
            use := snapshot.function_uses[use_index];
            if use.mode == .FOREIGN_DECLARATION {
                arguments := function_emission_arguments(
                    generation,
                    Function_Emission_Use_Index.{
                        owner = snapshot, value = use_index,
                    },
                );
                if !generation.success || !validate_captured_function_defaults(
                    generation, bindings, use.function_name, snapshot, arguments,
                ) return false;
            }
        }
        if !validate_captured_function_casts(
            generation, bindings, function, snapshot,
        ) return false;
    }
    return generation.success;
}

find_by_usr :: (generation: *Generator_State, usr: string) -> *Declaration {
    return cast(*Declaration) map_find(*generation.parse.by_usr, usr);
}

find_by_c_name :: (generation: *Generator_State, name: string) -> *Declaration {
    return cast(*Declaration) map_find(*generation.parse.by_c_name, name);
}

parse_source_files :: (generation: *Generator_State) -> bool {
    if !generation.success return false;
    generator := generation.generator;
    options := *generator.options;
    state := *generation.parse;

    if !options.source_files.count {
        report_error(generation, "Bindings_Generator: no source_files were given.");
        return false;
    }

    arguments: [..] string;
    arguments.allocator = generation.allocator;
    defer array_free(arguments);

    is_cpp := false;
    for options.source_files {
        extension := path_extension(it);
        if extension == "cpp" || extension == "hpp" || extension == "cc" || extension == "hh" || extension == "cxx" || extension == "hxx" || extension == "C" || extension == "H" is_cpp = true;
    }
    if !add_graph_items(generation, *arguments, "-x", ifx is_cpp then "c++" else "c") return false;

    for options.include_paths if !add_graph_items(generation, *arguments, format_operation_string(generation, "-I%", it)) return false;
    asked_for_defaults := false;
    for options.system_include_paths {
        if it == GENERATOR_DEFAULT_SYSTEM_INCLUDE_PATH {
            asked_for_defaults = true;
            for path: get_default_system_include_paths() if !add_graph_items(generation, *arguments, "-isystem", path) return false;
        } else {
            if !add_graph_items(generation, *arguments, "-isystem", it) return false;
        }
    }
    // Searched only after libclang's own defaults, so a host where libclang
    // already knows the C library sees no difference, and one where it does
    // not (NixOS) still finds <stdlib.h>. The host's headers only describe
    // the host's target.
    use_host_headers := options.use_host_system_include_fallback && !asked_for_defaults && options.os == OS && options.cpu == CPU;
    if use_host_headers && !explicit_system_headers(options.extra_clang_arguments) {
        for path: get_default_system_include_paths() if !add_graph_items(generation, *arguments, "-idirafter", path) return false;
    }
    if options.try_to_preserve_comments if !add_graph_items(generation, *arguments, "-fparse-all-comments") return false;
    if !add_parser_sysroot(generation, *arguments) return false;
    target := target_triple(generation, options.os, options.cpu);
    if !generation.success return false;
    if target if !add_graph_items(generation, *arguments, "-target", target) return false;
    // libclang's driver can construct cwd-relative builtin include entries
    // even when CIndexer locates the installed library and resource directory.
    if libclang_state.resources if !add_graph_items(generation, *arguments,
        format_operation_string(generation, "-resource-dir=%", libclang_state.resources)) return false;
    for options.extra_clang_arguments if !add_graph_items(generation, *arguments, it) return false;

    for arguments {
        if it == "-x" && it_index + 1 < arguments.count {
            is_cpp = arguments[it_index + 1] == "c++" || arguments[it_index + 1] == "objective-c++";
        }
    }
    state.cxx_input = is_cpp;
    generation.index = clang_createIndex(0, 0);
    if !generation.index {
        report_error(generation, "Bindings_Generator: could not create the libclang index.");
        return false;
    }
    if !init_c_integer_profile(generation, arguments) return false;

    // One translation unit that includes every source file, so a header two
    // sources share is parsed, and emitted, once.
    working_directory_allocator := context.allocator;
    working_directory := get_working_directory();
    defer free(working_directory.data, working_directory_allocator);
    if !working_directory.data {
        report_error(generation, "Bindings_Generator: could not obtain the working directory.");
        return false;
    }
    main_pattern := ifx OS == .WINDOWS then "%\\__Bindings_Generator_sources.%" else "%/__Bindings_Generator_sources.%";
    main_name := format_operation_string(generation, main_pattern, working_directory, ifx is_cpp then "hpp" else "h");
    if !generation.success return false;
    main_text: String_Builder;
    main_text.allocator = generation.allocator;
    defer free_buffers(*main_text);
    for options.source_files {
        path := it;
        #if OS == .WINDOWS {
            // Resolve drive-relative and rooted names using the current drive.
            path = windows_full_path(it);
            if !path {
                report_error(generation, "Bindings_Generator: could not resolve % (Windows error %).", it, Parser_Win.GetLastError());
                return false;
            }
        } else {
            if !is_absolute_path(path) path = format_operation_string(generation, "%/%", working_directory, path);
        }
        if !generation.success return false;
        if !file_exists(path) {
            report_error(generation, "Bindings_Generator: source_files entry \"%\" does not exist (resolved to \"%\").", it, path);
            return false;
        }
        print_to_builder(*main_text, "#include \"%\"\n", path);
    }
    main_contents := operation_builder_string(generation, *main_text);
    if !generation.success return false;
    state.main_file_name = copy_operation_string(generation, main_name);
    if !generation.success return false;

    c_arguments: [..] *u8;
    c_arguments.allocator = generation.allocator;
    defer array_free(c_arguments);
    for arguments if !add_graph_items(generation, *c_arguments, operation_c_string(generation, it)) return false;

    unsaved: CXUnsavedFile;
    unsaved.Filename = operation_c_string(generation, main_name);
    unsaved.Contents = main_contents.data;
    if !set_unsaved_length(generation, *unsaved, main_contents.count) return false;
    if !generation.success return false;

    parse_options := CX_Translation_Unit_Options.DETAILED_PREPROCESSING_RECORD | .SKIP_FUNCTION_BODIES;
    state.unit = clang_parseTranslationUnit(generation.index, unsaved.Filename, c_arguments.data, cast(s32) c_arguments.count, *unsaved, 1, cast(u32) parse_options);
    if !state.unit {
        report_error(generation, "libclang could not parse the source files (arguments: %).", join_temporary(arguments, " "));
        return false;
    }
    state.synthetic_file = clang_getFile(state.unit, unsaved.Filename);

    if !report_header_diagnostics(generation, "the source headers", true) return false;
    if !visit_parsed_sources(generation, state.unit, unsaved.Filename) return false;

    initial_inputs: [..] string;
    initial_inputs.allocator = generation.allocator;
    defer array_free(initial_inputs);
    // A child snapshot is shared only within one immutable parse. No cursor
    // (not even the root) can be used after reparsing the same TU handle.
    root := clang_getTranslationUnitCursor(state.unit);
    children := collect_clang_observations(generation, CXCursor, root, collect_child);
    defer free(children.data, generation.allocator);
    collect_user_macro_roots(generation, children, *initial_inputs);
    if !generation.success return false;
    user_root_count := initial_inputs.count;
    // These operand macros must join the closure before libclang answers the
    // effective-definition queries.
    if !capture_source_execution_policy(generation, *initial_inputs) return false;

    queries: [..] Macro_Query;
    queries.allocator = generation.allocator;
    defer array_free(queries);
    if initial_inputs.count {
        if !collect_macro_definitions(generation, children) return false;
        if !build_macro_query_closure(generation, initial_inputs, user_root_count, *queries) return false;
    }
    // A parsed-source observer can reject the second visit or change the files
    // between visits. Preserve that observable reparse even without queries.
    if queries.count || options.parsed_source_visitor {
        query_contents := append_macro_queries(generation, main_contents, *queries);
        if !generation.success return false;
        unsaved.Contents = operation_c_string(generation, query_contents);
        if !set_unsaved_length(generation, *unsaved, query_contents.count) return false;
        if !generation.success return false;

        // Reparse invalidates the first TU's cursors. Retire their indexes before
        // asking libclang to publish the final active object-like definitions.
        dispose_name_map(*state.macro_definition_by_name);
        array_reset(*state.macro_definitions);
        free(children.data, generation.allocator);
        children = .[];
        reparse_status := clang_reparseTranslationUnit(
            state.unit,
            1,
            *unsaved,
            clang_defaultReparseOptions(state.unit),
        );
        if reparse_status != 0 {
            report_error(generation, "Bindings_Generator: libclang could not reparse the effective macro query (status %).", reparse_status);
            return false;
        }
        state.synthetic_file = clang_getFile(state.unit, unsaved.Filename);
        if !report_header_diagnostics(generation, "the effective macro query") return false;
        if !visit_parsed_sources(generation, state.unit, unsaved.Filename) return false;
        if !source_policy_rebind_files(generation) return false;
        root = clang_getTranslationUnitCursor(state.unit);
        children = collect_clang_observations(generation, CXCursor, root, collect_child);
        if !generation.success return false;
        if queries.count && !collect_macro_definitions(generation, children) return false;
        if queries.count && !collect_effective_macro_references(generation, children, *queries) return false;
    }
    // Resolve the saved operands only after the reparse settled their macros.
    if !source_policy_resolve_pragma_operators(generation)
        || !source_policy_mark_expanded_pragma_macros(generation, root)
    {
        return false;
    }
    // Extra driver options can override the requested target. Do not infer
    // non-POD call transport from the host or an overridden target triple.
    if is_cpp && options.os == .LINUX {
        selected := clang_getTranslationUnitTargetInfo(state.unit);
        if selected {
            defer clang_TargetInfo_dispose(selected);
            state.linux_cpp_value_abi = take_operation_string(generation, clang_TargetInfo_getTriple(selected)) == target;
        }
    }
    // Build exact source scopes from the final TU before macro values or
    // declaration initializers are admitted.
    type_cursors: [..] CXCursor;
    type_cursors.allocator = generation.allocator;
    defer array_free(type_cursors);
    value_cursors: [..] CXCursor;
    value_cursors.allocator = generation.allocator;
    defer array_free(value_cursors);
    collect_c_type_inputs(generation, children, *type_cursors, *value_cursors);
    if !generation.success || !build_source_type_index(generation, type_cursors, *state.source_types)
        || !build_source_value_index(generation, value_cursors, *state.source_types)
    {
        return false;
    }

    // Every public declaration and source input now resolves against the same
    // final-TU scope identity.
    parse_scope_children(generation, children, null);
    if !generation.success return false;
    for * state.effective_macros {
        if !it.user_definition || it.function_like || is_null_cursor(it.cursor) continue;
        parse_macro(generation, it);
        if !generation.success return false;
    }
    // Publish visitor edits through identical definition nodes only.
    for * captured: state.initializer_macros {
        current := c_effective_macro(generation, captured.name);
        if current && current.declaration && clang_equalCursors(current.cursor, captured.cursor) != 0
            captured.declaration = current.declaration;
    }
    if !admit_graph_type_dependencies(generation) return false;
    if !prepare_float_lexical_queries(generation, arguments) return false;
    collect_macro_enums(generation);
    if !generation.success || !prepare_source_initializer_previews(generation) return false;
    return generation.success;
}

// Keep Clang's spelling and source coordinates. A reparse reports warnings
// again; show them once on the initial parse, but always show reparse errors.
report_header_diagnostics :: (generation: *Generator_State, phase: string, initial := false) -> bool {
    unit := generation.parse.unit;
    failed := false;
    display := clang_defaultDiagnosticDisplayOptions() | CXDiagnostic_DisplaySourceLocation | CXDiagnostic_DisplayColumn;
    for i: 0..cast(s64) clang_getNumDiagnostics(unit) - 1 {
        diagnostic := clang_getDiagnostic(unit, cast(u32) i);
        defer clang_disposeDiagnostic(diagnostic);
        severity := clang_getDiagnosticSeverity(diagnostic);
        is_error := severity == .Error || severity == .Fatal;
        if !is_error && !(initial && generation.generator.options.log_unsupported && severity == .Warning) continue;
        text := take_operation_string(generation, clang_formatDiagnostic(diagnostic, display));
        if !generation.success return false;
        if is_error {
            log_error("%", text);
            failed = true;
        } else {
            log("%", text);
        }
    }
    if failed report_error(generation, "Bindings_Generator: libclang rejected %. Check source_files, include_paths and extra_clang_arguments.", phase);
    return generation.success;
}

prepare_source_initializer_previews :: (generation: *Generator_State) -> bool {
    if !generation.success return false;
    bindings: Current_Bindings;
    built := current_global_bindings_build(generation, *bindings);
    defer current_bindings_dispose(*bindings);
    if !built.succeeded {
        report_error(generation, built.cause);
        return false;
    }
    for generation.info.keys {
        if !it continue;
        declaration := cast(*Declaration) it;
        info := cast(*Declaration_Info) generation.info.values[it_index];
        if !info.has_source_input || is_null_cursor(info.source_initializer_cursor) continue;
        if info.source_context.cxx && info.source_initializer_cursor.kind == .ParmDecl && declaration.type {
            target := ifx declaration.type.pointer_to then declaration.type.pointer_to else declaration.type;
            if target.type_of_struct && (info.source_type.kind == .LValueReference || !declaration.type.pointer_to) {
                info.source_constructor = checked_cpp_constructor(generation, info, target.type_of_struct);
                if !info.source_constructor {
                    report_error(generation,
                        "Bindings_Generator: C++ default % for % at %:% requires a value constructor with direct, ordered field initializers and an empty body. Supply a simple float record or a C wrapper.",
                        declaration.name, target.type_of_struct.name, info.source_context.file_name, info.source_context.line);
                    return false;
                }
                expression, reason := cpp_constructor_projection(generation, *bindings, declaration, info);
                if !expression {
                    report_error(generation, "Bindings_Generator: cannot project C++ default %: %.", declaration.name, reason);
                    return false;
                }
                info_of(generation, info.source_constructor.parent).cpp_value_record = .CONSTRUCTED;
                declaration.expression = expression;
                if !record_source_projection(generation, info, expression) return false;
                continue;
            }
        }
        value := evaluate_c_source_initializer(generation, declaration, *bindings);
        if !generation.success return false;
        if value.status != .VALUE {
            if declaration.parent && declaration.parent.kind == .ENUM && info.has_enum_constant && value.status != .CYCLE {
                continue;
            }
            if declaration.parent && declaration.parent.kind == .ENUM {
                report_error(
                    generation,
                    "Bindings_Generator: enum initializer % cannot be prepared from its current C source: %.",
                    declaration.name,
                    value.reason,
                );
            } else {
                report_error(
                    generation,
                    "Bindings_Generator: default initializer % cannot be prepared from its current C source: %.",
                    declaration.name,
                    value.reason,
                );
            }
            return false;
        }
        value = c_convert_source_initializer(
            generation, *bindings, declaration, info.source_initializer_cursor, value,
            info.source_context,
        );
        if !generation.success return false;
        if value.status != .VALUE {
            report_error(
                generation,
                "Bindings_Generator: source initializer % does not fit its declared C type: %.",
                declaration.name,
                value.reason,
            );
            return false;
        }
        literal_kind := Literal_Kind.INTEGER;
        is_enum_member := declaration.parent && declaration.parent.kind == .ENUM;
        if value.is_float literal_kind = .FLOATING_POINT;
        else if value.is_string literal_kind = .STRING;
        else if !value.is_pointer && value.value.type.rank == .BOOL literal_kind = .BOOL;
        else if !is_enum_member && value.parsed_demand
            && value.parsed_demand.root_is_character
            literal_kind = .CHARACTER;
        raw := c_source_value_jai_expression(
            generation, value, value.parsed_demand, *bindings,
            enum_member = is_enum_member,
        );
        if !generation.success || !raw {
            report_error(generation, "Bindings_Generator: source initializer % has no public Jai Literal projection.", declaration.name);
            return false;
        }
        literal: *Literal;
        if declaration.expression && declaration.expression.kind == .LITERAL {
            literal = cast(*Literal) declaration.expression;
        } else {
            literal = new_graph_object(generation, Literal);
            if !literal return false;
            declaration.expression = cast(*Expression) literal;
        }
        literal.literal_kind = literal_kind;
        if !set_graph_raw_value(generation, literal, raw) return false;
        if declaration.parent && declaration.parent.kind == .ENUM {
            // This preview pass can replace a retained value within the same view.
            if info.enum_constant.bits != value.value.bits
                || info.enum_constant.type.is_signed != value.value.type.is_signed
                || info.enum_constant.type.width != value.value.type.width
            {
                row := cast(*Current_Binding_Row) map_find(*bindings.by_declaration, declaration.parent);
                if row row.enum_range = .{};
            }
            info.enum_constant = value.value;
            info.has_enum_constant = true;
            info.enum_preview = copy_operation_string(generation, literal.raw_value);
            if !generation.success return false;
        }
        if !record_source_preview(generation, info, literal) return false;
    }
    return generation.success;
}

Initializer_Macro_Witness :: struct {
    name: string;
    cursor: CXCursor;
}

// Preprocessing cursors identify the direct invocation. For dependencies,
// ask which definition supplied a token to the AST at that exact site.
// A zero-width range preserves the spelling location even across includes;
// querying the identifier in the replacement would see the final dictionary.
initializer_macro_witnesses :: (
    generation: *Generator_State, expression: CXCursor, site: Source_Location,
    witnesses: *[..] Initializer_Macro_Witness,
) -> bool {
    unit := generation.parse.unit;
    pending: [..] CXCursor;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    array_add(*pending, expression);
    while pending.count {
        node := pending[pending.count - 1];
        pending.count -= 1;
        children := collect_clang_observations(generation, CXCursor, node, collect_child);
        defer free(children.data, generation.allocator);
        for children array_add(*pending, it);
        start := clang_getRangeStart(clang_getCursorExtent(node));
        file: CXFile;
        offset: u32;
        clang_getExpansionLocation(start, *file, null, null, *offset);
        if file != site.file || offset != site.offset continue;
        tokens: *CXToken;
        count: u32;
        clang_tokenize(unit, clang_getRange(start, start), *tokens, *count);
        defer clang_disposeTokens(unit, tokens, count);
        if count != 1 continue;
        definition := clang_getCursor(unit, clang_getTokenLocation(unit, tokens[0]));
        if definition.kind != .MacroDefinition continue;
        name := take_operation_string(generation, clang_getCursorSpelling(definition));
        if !generation.success return false;
        array_add(witnesses, .{name, definition});
    }
    return generation.success;
}

// Snapshot the reachable recipes at the *invocation*, not the outer macro's
// definition. Use operation-owned indices for cycles and shared dependencies.
capture_initializer_macro :: (generation: *Generator_State, expression: CXCursor, native_token: CXToken, token: *Macro_Token) -> bool {
    state := *generation.parse;
    location := clang_getTokenLocation(state.unit, native_token);
    expansion := clang_getCursor(state.unit, location);
    if expansion.kind != .MacroExpansion {
        token.macro_disabled = true;
        return true;
    }
    cursor := clang_getCursorReferenced(expansion);
    if cursor.kind != .MacroDefinition {
        token.macro_lookup = .UNPROVEN;
        return true;
    }
    // A keyword spelling can be a preprocessing identifier too. Preserve
    // its keyword kind only when there was no macro invocation here.
    token.kind = .Identifier;
    site := cursor_position(expansion);
    first := state.initializer_macros.count;
    if !add_graph_items(generation, *state.initializer_macros, Effective_Macro.{name = token.text, cursor = cursor}) return false;
    token.macro_lookup = .INVOCATION;
    token.initializer_macro = first + 1;
    witnesses: [..] Initializer_Macro_Witness;
    witnesses.allocator = generation.allocator;
    defer array_free(witnesses);
    collected := false;
    replacement: [..] Macro_Token;
    replacement.allocator = generation.allocator;
    defer array_free(replacement);
    index := first;
    while index < state.initializer_macros.count {
        macro := state.initializer_macros[index];
        macro.function_like = clang_Cursor_isMacroFunctionLike(macro.cursor) != 0;
        array_reset(*replacement);
        if !macro_replacement_tokens(generation, macro.cursor, *replacement) return false;
        body := 0;
        if macro.function_like {
            while body < replacement.count && replacement[body].text != ")" body += 1;
            body += 1;
        }
        for * child: replacement {
            if it_index < body || (child.kind != .Identifier && child.kind != .Keyword) continue;
            formal := false;
            if macro.function_like for i: 1..body - 2 if replacement[i].text == child.text { formal = true; break; }
            if formal continue;
            if !map_contains(*state.macro_definition_by_name, child.text) && !begins_with(child.text, "__jai_bindings_") {
                child.macro_disabled = true;
                continue;
            }
            child.macro_lookup = .UNPROVEN;
            if child.kind == .Keyword continue;
            if !collected {
                if !initializer_macro_witnesses(generation, expression, site, *witnesses) return false;
                collected = true;
            }
            definition: CXCursor;
            for witness: witnesses {
                if witness.name != child.text continue;
                if definition.kind == .MacroDefinition && !clang_equalCursors(definition, witness.cursor) {
                    definition = .{};
                    break;
                }
                definition = witness.cursor;
            }
            if definition.kind != .MacroDefinition continue;
            child.macro_lookup = .INVOCATION;
            nested := first;
            while nested < state.initializer_macros.count && state.initializer_macros[nested].name != child.text nested += 1;
            if nested == state.initializer_macros.count && !add_graph_items(generation, *state.initializer_macros,
                Effective_Macro.{name = child.text, cursor = definition}) return false;
            child.initializer_macro = nested + 1;
        }
        macro.replacement_tokens = append_c_source_tokens(generation, replacement);
        state.initializer_macros[index] = macro;
        index += 1;
    }
    return generation.success;
}

capture_source_initializer :: (
    generation: *Generator_State,
    declaration: *Declaration,
    cursor: CXCursor,
) -> bool {
    if !generation.success return false;
    expression := initializer_expression(cursor);
    if is_null_cursor(expression) return false;
    tokens: [..] Macro_Token;
    tokens.allocator = generation.allocator;
    defer array_free(tokens);
    native_tokens: *CXToken;
    count: u32;
    // A macro at the start of the expression can make clang_tokenize lex
    // from the definition through the use. Keep the invocation tokens so
    // subsequent visitor edits still participate in macro expansion.
    extent := clang_getCursorExtent(expression);
    file: CXFile;
    offset: u32;
    clang_getExpansionLocation(clang_getRangeStart(extent), *file, null, null, *offset);
    start := clang_getLocationForOffset(generation.parse.unit, file, offset);
    range := clang_getRange(start, clang_getRangeEnd(extent));
    clang_tokenize(generation.parse.unit, range, *native_tokens, *count);
    defer clang_disposeTokens(generation.parse.unit, native_tokens, count);
    for token_index: 0..cast(s64) count - 1 {
        native_token := native_tokens[token_index];
        text := take_operation_string(
            generation, clang_getTokenSpelling(generation.parse.unit, native_token),
        );
        if !generation.success return false;
        token := Macro_Token.{kind = clang_getTokenKind(native_token), text = text};
        if (token.kind == .Identifier || token.kind == .Keyword)
            && !capture_initializer_macro(generation, expression, native_token, *token) return false;
        array_add(*tokens, token);
    }
    if !tokens.count return false;
    source_context := source_context_for_cursor(generation, expression, semantic_owner = declaration);
    if !generation.success return false;
    info := info_of(generation, declaration);
    if !generation.success || !info return false;
    info.source_tokens = append_c_source_tokens(generation, tokens);
    info.has_source_input = true;
    info.source_context = source_context;
    info.source_initializer_cursor = cursor;
    return true;
}

take_string :: (generation: *Generator_State, s: CXString) -> string {
    defer clang_disposeString(s);
    c := clang_getCString(s);
    return copy_graph_string(generation, to_string(c));
}

take_operation_string :: (generation: *Generator_State, s: CXString) -> string {
    defer clang_disposeString(s);
    return copy_operation_string(generation, to_string(clang_getCString(s)));
}

cursor_spelling :: (generation: *Generator_State, cursor: CXCursor) -> string {
    if !generation.success return "";
    return take_string(generation, clang_getCursorSpelling(cursor));
}

cursor_usr :: (generation: *Generator_State, cursor: CXCursor) -> string {
    if !generation.success return "";
    return take_operation_string(generation, clang_getCursorUSR(clang_getCanonicalCursor(cursor)));
}

// Anonymous records can share a USR with their siblings; their position
// tells them apart.
record_key :: (generation: *Generator_State, cursor: CXCursor) -> string {
    if !generation.success return "";
    usr := cursor_usr(generation, cursor);
    if !generation.success return "";
    if !clang_Cursor_isAnonymous(cursor) return usr;
    canonical := clang_getCanonicalCursor(cursor);
    file: CXFile;
    line: u32;
    column: u32;
    offset: u32;
    clang_getExpansionLocation(clang_getCursorLocation(canonical), *file, *line, *column, *offset);
    return format_operation_string(generation, "%@%:%", usr, file, offset);
}

is_null_cursor :: (cursor: CXCursor) -> bool {
    return clang_Cursor_isNull(cursor) != 0;
}

cursor_position :: (cursor: CXCursor) -> Source_Location {
    result: Source_Location;
    clang_getExpansionLocation(clang_getCursorLocation(cursor), *result.file, *result.line, *result.column, *result.offset);
    return result;
}

location_of :: (cursor: CXCursor, known_position: *Source_Location = null) -> Source_Location, end_line: u32 {
    result := ifx known_position then known_position.* else cursor_position(cursor);
    extent := clang_getCursorExtent(cursor);
    start_file: CXFile;
    start_line: u32;
    end_line: u32;
    column: u32;
    offset: u32;
    clang_getExpansionLocation(clang_getRangeStart(extent), *start_file, *start_line, *column, *offset);
    end_file: CXFile;
    clang_getExpansionLocation(clang_getRangeEnd(extent), *end_file, *end_line, *column, *offset);
    if start_line && start_line < result.line result.line = start_line;
    return result, max(end_line, result.line);
}

source_context_for_cursor :: (
    generation: *Generator_State,
    cursor: CXCursor,
    macro_definition := false,
    known_position: *Source_Location = null,
    semantic_owner: *Declaration = null,
) -> C_Source_Context {
    position := ifx known_position then known_position.* else cursor_position(cursor);
    context: C_Source_Context;
    context.source_file = position.file;
    context.line = position.line;
    context.column = position.column;
    context.offset = position.offset;
    policy_file := cast(*C_Source_Policy_File) map_find(
        *generation.parse.source_policy_by_file, cast(*void) position.file,
    );
    context.file_name = ifx policy_file then policy_file.name else file_name_of(generation, position.file);
    context.cxx = generation.parse.cxx_input;
    context.os = generation.generator.options.os;
    context.cpu = generation.generator.options.cpu;
    context.integer_profile = *generation.c_integer_profile;
    context.float_profile = *generation.c_float_profile;
    if macro_definition {
        return context;
    }
    policy := source_policy_state_at_file(generation, policy_file, position.offset);
    context.source_fp_flags = policy.fp_flags;
    context.source_fp_policy_unknown = policy.fp_unknown;
    context.source_charset_unsupported = policy.charset_unsupported;
    context.source_charset_unknown = policy.charset_unknown;
    context.source_charset_utf8_override = policy.charset_utf8_override;
    if !generation.success return .{};
    // The initializer already knows its owner. Qualify names through the
    // semantic parents even then: the lexical and semantic scopes can differ.
    context.semantic_owner = semantic_owner;
    scopes: [..] string;
    scopes.allocator = generation.allocator;
    defer array_free(scopes);
    parent := clang_getCursorSemanticParent(cursor);
    while parent.kind != .TranslationUnit && !is_null_cursor(parent) {
        kind := parent.kind;
        if kind == .Namespace || kind == .StructDecl || kind == .UnionDecl
            || kind == .ClassDecl || kind == .EnumDecl
        {
            name := take_operation_string(generation, clang_getCursorSpelling(parent));
            if !generation.success return .{};
            if name && !is_anonymous_spelling(name) {
                array_add(*scopes, name);
            }
            if !context.semantic_owner {
                usr := clang_getCursorUSR(clang_getCanonicalCursor(parent));
                defer clang_disposeString(usr);
                context.semantic_owner = find_by_usr(generation, to_string(clang_getCString(usr)));
            }
        }
        parent = clang_getCursorSemanticParent(parent);
    }
    if !generation.success || !scopes.count return context;
    if scopes.count == 1 {
        context.lookup_scope = scopes[0];
        return context;
    }
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    index := scopes.count;
    while index > 0 {
        index -= 1;
        if builder_string_length(*builder) append(*builder, "::");
        append(*builder, scopes[index]);
    }
    context.lookup_scope = operation_builder_string(generation, *builder);
    return context;
}

source_policy_file_for_cx_file :: (
    generation: *Generator_State,
    file: CXFile,
) -> *C_Source_Policy_File {
    if !generation.success || !file return null;
    existing, found := map_find(
        *generation.parse.source_policy_by_file,
        cast(*void) file,
    );
    if found return cast(*C_Source_Policy_File) existing;
    policy_file := New(C_Source_Policy_File, allocator = generation.allocator);
    if !policy_file {
        report_error(generation, "Bindings_Generator: could not allocate source-policy custody.");
        return null;
    }
    policy_file.file = file;
    policy_file.name = file_name_of(generation, file);
    policy_file.skipped_ranges.allocator = generation.allocator;
    policy_file.directives.allocator = generation.allocator;
    policy_file.includes.allocator = generation.allocator;
    policy_file.pragma_operators.allocator = generation.allocator;
    policy_file.pragma_macros.allocator = generation.allocator;
    if !generation.success || !policy_file.name {
        array_free(policy_file.skipped_ranges);
        array_free(policy_file.directives);
        array_free(policy_file.includes);
        array_free(policy_file.pragma_operators);
        array_free(policy_file.pragma_macros);
        free(policy_file, generation.allocator);
        if generation.success
            report_error(generation, "Bindings_Generator: could not retain source-policy custody.");
        return null;
    }
    array_add(*generation.parse.source_policy_files, policy_file);
    if !map_set(
        *generation.parse.source_policy_by_file,
        cast(*void) file,
        policy_file,
    ) {
        generation.parse.source_policy_files.count -= 1;
        array_free(policy_file.skipped_ranges);
        array_free(policy_file.directives);
        array_free(policy_file.includes);
        array_free(policy_file.pragma_operators);
        array_free(policy_file.pragma_macros);
        free(policy_file, generation.allocator);
        report_error(generation, "Bindings_Generator: could not index source-policy custody.");
        return null;
    }
    return policy_file;
}

// Libclang's source buffers are counted, not C strings. Keep delimiter
// searches bounded even across embedded NULs.
#if OS == .WINDOWS {
    memchr :: (data: *u8, byte: s32, size: u64) -> *u8 {
        at := find_index_from_left(string.{data = data, count = xx size}, cast(u8) byte);
        if at < 0 return null;
        return data + at;
    }
    memmem :: (data: *u8, size: u64, pattern: *u8, length: u64) -> *u8 {
        at := find_index_from_left(string.{data = data, count = xx size}, string.{data = pattern, count = xx length});
        if at < 0 return null;
        return data + at;
    }
} else {
memchr :: (data: *u8, byte: s32, size: u64) -> *u8 #foreign libc;
memmem :: (data: *u8, size: u64, pattern: *u8, length: u64) -> *u8 #foreign libc;
}

source_policy_space_character :: (character: u8) -> bool {
    return character == #char " " || character == #char "\t"
        || character == #char "\r" || character == #char "\v"
        || character == #char "\f";
}

source_policy_next_word :: (text: string, position: *s64) -> string {
    while position.* < text.count && source_policy_space_character(text[position.*]) {
        position.* += 1;
    }
    start := position.*;
    while position.* < text.count
        && !source_policy_space_character(text[position.*])
    {
        position.* += 1;
    }
    return slice(text, start, position.* - start);
}

source_policy_skip_space :: (text: string, position: *s64) {
    while position.* < text.count && source_policy_space_character(text[position.*]) {
        position.* += 1;
    }
}

source_policy_execution_charset_is_utf8 :: (
    directive: string,
    position: *s64,
) -> bool {
    name := "execution_character_set";
    if position.* + name.count > directive.count
        || slice(directive, position.*, name.count) != name
    {
        return false;
    }
    position.* += name.count;
    source_policy_skip_space(directive, position);
    if position.* >= directive.count || directive[position.*] != #char "(" return false;
    position.* += 1;
    source_policy_skip_space(directive, position);
    if position.* >= directive.count || directive[position.*] != #char "\"" return false;
    position.* += 1;
    start := position.*;
    while position.* < directive.count && directive[position.*] != #char "\""
        && directive[position.*] != #char "\\"
    {
        position.* += 1;
    }
    if position.* >= directive.count || directive[position.*] != #char "\"" return false;
    charset := slice(directive, start, position.* - start);
    charset_supported := c_ascii_equal_ignore_case(charset, "UTF-8")
        || c_ascii_equal_ignore_case(charset, "UTF8");
    position.* += 1;
    source_policy_skip_space(directive, position);
    if position.* >= directive.count || directive[position.*] != #char ")" return false;
    position.* += 1;
    while position.* < directive.count {
        source_policy_skip_space(directive, position);
        if position.* >= directive.count return charset_supported;
        if position.* + 1 < directive.count
            && directive[position.*] == #char "/"
            && directive[position.* + 1] == #char "/"
        {
            return charset_supported;
        }
        if position.* + 1 >= directive.count
            || directive[position.*] != #char "/"
            || directive[position.* + 1] != #char "*"
        {
            return false;
        }
        position.* += 2;
        while position.* + 1 < directive.count
            && !(directive[position.*] == #char "*"
                && directive[position.* + 1] == #char "/")
        {
            position.* += 1;
        }
        if position.* + 1 >= directive.count return false;
        position.* += 2;
    }
    return charset_supported;
}

source_policy_directive_text :: (
    text: string,
    block_comment: *bool,
) -> string {
    position: s64;
    if text.count >= 3 && text[0] == 0xef && text[1] == 0xbb && text[2] == 0xbf
        position = 3;
    while position < text.count {
        if block_comment.* {
            while position + 1 < text.count
                && !(text[position] == #char "*" && text[position + 1] == #char "/")
            {
                position += 1;
            }
            if position + 1 >= text.count return "";
            position += 2;
            block_comment.* = false;
            continue;
        }
        if source_policy_space_character(text[position]) {
            position += 1;
            continue;
        }
        if position + 1 < text.count && text[position] == #char "/"
            && text[position + 1] == #char "*"
        {
            block_comment.* = true;
            position += 2;
            continue;
        }
        if position + 1 < text.count && text[position] == #char "/"
            && text[position + 1] == #char "/"
        {
            return "";
        }
        if text[position] != #char "#" return "";
        position += 1;
        while position < text.count {
            if source_policy_space_character(text[position]) {
                position += 1;
                continue;
            }
            if position + 1 < text.count && text[position] == #char "/"
                && text[position + 1] == #char "/"
            {
                return "";
            }
            if position + 1 < text.count && text[position] == #char "/"
                && text[position + 1] == #char "*"
            {
                position += 2;
                while position + 1 < text.count
                    && !(text[position] == #char "*" && text[position + 1] == #char "/")
                {
                    position += 1;
                }
                if position + 1 >= text.count {
                    block_comment.* = true;
                    return "";
                }
                position += 2;
                continue;
            }
            return trim(slice(text, position, text.count - position));
        }
    }
    return "";
}

source_policy_event_for_line :: (
    line: string,
    offset: u32,
    block_comment: *bool,
) -> C_Source_Policy_Event, bool {
    return source_policy_event_for_directive(source_policy_directive_text(line, block_comment), offset);
}

source_policy_event_for_directive :: (directive: string, offset: u32) -> C_Source_Policy_Event, bool {
    event: C_Source_Policy_Event;
    if !directive return event, false;
    position: s64;
    if source_policy_next_word(directive, *position) != "pragma" return event, false;
    pragma_start := position;
    pragma := source_policy_next_word(directive, *position);
    event.offset = offset;
    if pragma == "STDC" {
        family := source_policy_next_word(directive, *position);
        mode := source_policy_next_word(directive, *position);
        if family == "FENV_ACCESS" {
            if mode == "ON" event.fp_set |= .FENV_ACCESS;
            else if mode == "OFF" || mode == "DEFAULT" event.fp_clear |= .FENV_ACCESS;
            else event.fp_unknown = true;
            return event, true;
        }
        if family == "FP_CONTRACT" {
            if mode == "ON" event.fp_set |= .FP_CONTRACT;
            else if mode == "OFF" || mode == "DEFAULT" event.fp_clear |= .FP_CONTRACT;
            else event.fp_unknown = true;
            return event, true;
        }
        return event, false;
    }
    if pragma == "clang" {
        if source_policy_next_word(directive, *position) != "fp" return event, false;
        rest := trim(slice(directive, position, directive.count - position));
        if contains(rest, "push") event.fp_push = true;
        if contains(rest, "pop") event.fp_pop = true;
        contract_enabled := contains(rest, "contract(fast)")
            || contains(rest, "contract(on)");
        contract_disabled := contains(rest, "contract(off)");
        if contract_enabled && contract_disabled event.fp_unknown = true;
        if contract_enabled event.fp_set |= .FP_CONTRACT;
        else if contract_disabled event.fp_clear |= .FP_CONTRACT;
        else if contains(rest, "contract") event.fp_unknown = true;
        reassociation_enabled := contains(rest, "reassociate(on)");
        reassociation_disabled := contains(rest, "reassociate(off)");
        if reassociation_enabled && reassociation_disabled event.fp_unknown = true;
        if reassociation_enabled event.fp_set |= .REASSOCIATION;
        else if reassociation_disabled event.fp_clear |= .REASSOCIATION;
        else if contains(rest, "reassociate") event.fp_unknown = true;
        exceptions_enabled := contains(rest, "exceptions(strict)")
            || contains(rest, "exceptions(maytrap)");
        exceptions_disabled := contains(rest, "exceptions(ignore)");
        if exceptions_enabled && exceptions_disabled event.fp_unknown = true;
        if exceptions_enabled event.fp_set |= .EXCEPTION_CONTROL;
        else if exceptions_disabled event.fp_clear |= .EXCEPTION_CONTROL;
        else if contains(rest, "exceptions") event.fp_unknown = true;
        rounding_dynamic := contains(rest, "rounding(dynamic)");
        rounding_nearest := contains(rest, "rounding(tonearest)");
        if rounding_dynamic && rounding_nearest event.fp_unknown = true;
        if rounding_dynamic event.fp_set |= .DYNAMIC_ROUNDING;
        else if rounding_nearest event.fp_clear |= .DYNAMIC_ROUNDING;
        else if contains(rest, "rounding") event.fp_unknown = true;
        if !event.fp_set && !event.fp_clear && !event.fp_push && !event.fp_pop
            && !event.fp_unknown
        {
            event.fp_unknown = true;
        }
        return event, true;
    }
    charset_pragma_name := "execution_character_set";
    if pragma == charset_pragma_name
        || (pragma.count > charset_pragma_name.count
            && begins_with(pragma, charset_pragma_name)
            && pragma[charset_pragma_name.count] == #char "(")
    {
        charset_pragma := slice(
            directive, pragma_start, directive.count - pragma_start,
        );
        charset_position: s64;
        if !source_policy_execution_charset_is_utf8(
            charset_pragma, *charset_position,
        )
            event.charset_unsupported = true;
        else event.charset_reset = true;
        return event, true;
    }
    float_control_name := "float_control";
    if pragma == float_control_name
        || (pragma.count > float_control_name.count
            && begins_with(pragma, float_control_name)
            && pragma[float_control_name.count] == #char "(")
    {
        rest := trim(slice(
            directive,
            pragma_start + float_control_name.count,
            directive.count - pragma_start - float_control_name.count,
        ));
        if rest == "pop" || rest == "(pop)" {
            event.fp_pop = true;
        } else if contains(rest, "push") {
            event.fp_push = true;
            event.fp_unknown = true;
        } else {
            event.fp_unknown = true;
        }
        return event, true;
    }
    if pragma == "GCC" {
        rest := trim(slice(directive, position, directive.count - position));
        if begins_with(rest, "push_options") {
            event.fp_push = true;
            event.fp_unknown = true;
            return event, true;
        }
        if begins_with(rest, "pop_options") {
            event.fp_pop = true;
            return event, true;
        }
        if begins_with(rest, "optimize") || begins_with(rest, "target")
        {
            event.fp_unknown = true;
            return event, true;
        }
    }
    return event, false;
}

Policy_Sort :: #import "Sort";

source_policy_range_start :: (range: C_Source_Policy_Range) -> u32 {
    return range.start;
}

source_policy_line_continues :: (line: string) -> bool {
    end := line.count;
    if end && line[end - 1] == #char "\r" end -= 1;
    return end > 0 && line[end - 1] == #char "\\";
}

source_policy_identifier_char :: (character: u8) -> bool {
    lowered := to_lower(character);
    return (lowered >= #char "a" && lowered <= #char "z")
        || (character >= #char "0" && character <= #char "9")
        || character == #char "_";
}

C_Source_Policy_Lexical_State :: struct {
    block_comment: bool;
    line_comment: bool;
    string_quote: u8;
    raw_string: bool;
    raw_delimiter: string;
}

source_policy_raw_string_start :: (
    line: string,
    position: s64,
) -> string, s64, bool, bool {
    delimiter: string;
    after_open: s64;
    if position && source_policy_identifier_char(line[position - 1]) return "", position, false, true;
    quote_position := -1;
    if position + 4 <= line.count && slice(line, position, 4) == "u8R\"" {
        quote_position = position + 3;
    } else if position + 3 <= line.count
        && (slice(line, position, 3) == "uR\""
            || slice(line, position, 3) == "UR\""
            || slice(line, position, 3) == "LR\"")
    {
        quote_position = position + 2;
    } else if position + 2 <= line.count && slice(line, position, 2) == "R\"" {
        quote_position = position + 1;
    }
    if quote_position < 0 return "", position, false, true;

    delimiter_start := quote_position + 1;
    cursor := delimiter_start;
    while cursor < line.count && line[cursor] != #char "(" {
        character := line[cursor];
        if character <= #char " " || character == #char ")" || character == #char "\\"
            || cursor - delimiter_start >= 16
        {
            return "", position, true, false;
        }
        cursor += 1;
    }
    if cursor >= line.count return "", position, true, false;
    delimiter = slice(line, delimiter_start, cursor - delimiter_start);
    after_open = cursor + 1;
    return delimiter, after_open, true, true;
}

source_policy_unknown_event :: (offset: u32) -> C_Source_Policy_Event {
    event: C_Source_Policy_Event;
    event.offset = offset;
    event.fp_unknown = true;
    event.charset_unknown = true;
    return event;
}

source_policy_pragma_operand_tokens :: (
    line: string,
    operator_position: s64,
    tokens: *[..] Macro_Token,
) -> end_position: s64, valid: bool {
    position := operator_position + 7;
    source_policy_skip_space(line, *position);
    if position >= line.count || line[position] != #char "("
        return position, false;
    position += 1;
    depth: s64 = 1;
    while position < line.count {
        source_policy_skip_space(line, *position);
        if position >= line.count return line.count, false;
        if position + 1 < line.count && line[position] == #char "/"
            && line[position + 1] == #char "/"
        {
            return line.count, false;
        }
        if position + 1 < line.count && line[position] == #char "/"
            && line[position + 1] == #char "*"
        {
            position += 2;
            while position + 1 < line.count
                && !(line[position] == #char "*" && line[position + 1] == #char "/")
            {
                position += 1;
            }
            if position + 1 >= line.count return line.count, false;
            position += 2;
            continue;
        }

        token_start := position;
        delimiter, raw_after_open, is_raw_string, valid_raw_string :=
            source_policy_raw_string_start(line, position);
        if is_raw_string {
            if !valid_raw_string return line.count, false;
            position = raw_after_open;
            closed := false;
            while position + delimiter.count + 1 < line.count {
                if line[position] == #char ")"
                    && slice(line, position + 1, delimiter.count) == delimiter
                    && line[position + delimiter.count + 1] == #char "\""
                {
                    position += delimiter.count + 2;
                    closed = true;
                    break;
                }
                position += 1;
            }
            if !closed return line.count, false;
            array_add(tokens, .{
                kind = .Literal,
                text = slice(line, token_start, position - token_start),
            });
            continue;
        }

        quote_position := position;
        if position + 3 <= line.count && slice(line, position, 3) == "u8\"" {
            quote_position += 2;
        } else if position + 2 <= line.count
            && (line[position] == #char "u" || line[position] == #char "U"
                || line[position] == #char "L")
            && line[position + 1] == #char "\""
        {
            quote_position += 1;
        }
        if quote_position < line.count
            && (line[quote_position] == #char "\"" || line[quote_position] == #char "'")
        {
            quote := line[quote_position];
            position = quote_position + 1;
            escaped := false;
            closed := false;
            while position < line.count {
                character := line[position];
                position += 1;
                if escaped {
                    escaped = false;
                    continue;
                }
                if character == #char "\\" {
                    escaped = true;
                    continue;
                }
                if character == quote {
                    closed = true;
                    break;
                }
            }
            if !closed return line.count, false;
            array_add(tokens, .{
                kind = .Literal,
                text = slice(line, token_start, position - token_start),
            });
            continue;
        }

        character := line[position];
        if character == #char "(" {
            depth += 1;
            position += 1;
            array_add(tokens, .{kind = .Punctuation, text = "("});
            continue;
        }
        if character == #char ")" {
            depth -= 1;
            position += 1;
            if depth == 0 return position, true;
            array_add(tokens, .{kind = .Punctuation, text = ")"});
            continue;
        }
        if source_policy_identifier_char(character)
            && !(character >= #char "0" && character <= #char "9")
        {
            position += 1;
            while position < line.count
                && source_policy_identifier_char(line[position])
            {
                position += 1;
            }
            array_add(tokens, .{
                kind = .Identifier,
                text = slice(line, token_start, position - token_start),
            });
            continue;
        }
        if character >= #char "0" && character <= #char "9" {
            position += 1;
            while position < line.count
                && (source_policy_identifier_char(line[position])
                    || line[position] == #char ".")
            {
                position += 1;
            }
            array_add(tokens, .{
                kind = .Literal,
                text = slice(line, token_start, position - token_start),
            });
            continue;
        }
        position += 1;
        array_add(tokens, .{
            kind = .Punctuation,
            text = slice(line, token_start, 1),
        });
    }
    return line.count, false;
}

source_policy_pragma_event_for_tokens :: (
    generation: *Generator_State,
    operand: [] Macro_Token,
) -> event: C_Source_Policy_Event, relevant: bool {
    unknown_event: C_Source_Policy_Event;
    unknown_event.fp_unknown = true;
    unknown_event.charset_unknown = true;
    expanded: [..] Macro_Token;
    expanded.allocator = generation.allocator;
    defer array_free(expanded);
    expansion := expand_c_token_sequence(
        generation, operand, "", *expanded,
    );
    if !generation.success || expansion.status != .VALUE return unknown_event, true;

    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    source_context: C_Source_Context;
    // Policy keywords are ASCII; non-ASCII escapes need a source encoding
    // decision the policy scanner does not own.
    source_context.source_charset_unknown = true;
    for expanded {
        if !c_is_c_string_literal_token(it.text) return unknown_event, true;
        decoded, reason := c_decode_string_literal(
            generation, it.text, source_context,
        );
        if reason return unknown_event, true;
        append(*builder, decoded);
    }
    pragma_text := operation_builder_string(generation, *builder);
    if !generation.success return unknown_event, true;
    synthetic_line := format_operation_string(generation, "#pragma %", pragma_text);
    if !generation.success return unknown_event, true;
    block_comment := false;
    event, recognized := source_policy_event_for_line(
        synthetic_line, 0, *block_comment,
    );
    if recognized return event, true;
    if source_policy_pragma_word_is(pragma_text, "pack")
        || source_policy_pragma_word_is(pragma_text, "message")
        || source_policy_pragma_word_is(pragma_text, "comment")
        || source_policy_pragma_word_is(pragma_text, "once")
        || source_policy_pragma_word_is(pragma_text, "GCC diagnostic")
        || source_policy_pragma_word_is(pragma_text, "clang diagnostic")
    {
        return event, false;
    }
    return unknown_event, true;
}

source_policy_pragma_word_is :: (text: string, word: string) -> bool {
    if text == word return true;
    if text.count <= word.count || !begins_with(text, word) return false;
    return source_policy_space_character(text[word.count])
        || text[word.count] == #char "(";
}

source_policy_line_has_pragma_operator :: (
    line: string,
    offset: u32,
    has_line_ending: bool,
    state: *C_Source_Policy_Lexical_State,
    start_position: s64 = 0,
) -> found: bool, unknown: bool, found_offset: u32 {
    if state.line_comment {
        state.line_comment = has_line_ending && source_policy_line_continues(line);
        return false, false, 0;
    }
    position := start_position;
    while position < line.count {
        if state.raw_string {
            found_close := false;
            while position < line.count {
                if line[position] == #char ")"
                    && position + state.raw_delimiter.count + 1 < line.count
                    && slice(
                        line,
                        position + 1,
                        state.raw_delimiter.count,
                    ) == state.raw_delimiter
                    && line[position + state.raw_delimiter.count + 1] == #char "\""
                {
                    position += state.raw_delimiter.count + 2;
                    state.raw_string = false;
                    state.raw_delimiter = "";
                    found_close = true;
                    break;
                }
                position += 1;
            }
            if !found_close {
                if has_line_ending return false, false, 0;
                return false, true, offset;
            }
            continue;
        }
        if state.block_comment {
            while position + 1 < line.count
                && !(line[position] == #char "*" && line[position + 1] == #char "/")
            {
                position += 1;
            }
            if position + 1 >= line.count {
                if has_line_ending return false, false, 0;
                return false, true, offset;
            }
            position += 2;
            state.block_comment = false;
            continue;
        }
        if state.string_quote != 0 {
            quote := state.string_quote;
            escaped := false;
            closed := false;
            while position < line.count {
                character := line[position];
                position += 1;
                if escaped {
                    escaped = false;
                    continue;
                }
                if character == #char "\\" {
                    escaped = true;
                    continue;
                }
                if character == quote {
                    state.string_quote = 0;
                    closed = true;
                    break;
                }
            }
            if !closed {
                if has_line_ending && source_policy_line_continues(line)
                    return false, false, 0;
                return false, true, offset;
            }
            continue;
        }
        if position + 1 < line.count && line[position] == #char "/"
            && line[position + 1] == #char "/"
        {
            state.line_comment = has_line_ending && source_policy_line_continues(line);
            return false, false, 0;
        }
        if position + 1 < line.count && line[position] == #char "/"
            && line[position + 1] == #char "*"
        {
            state.block_comment = true;
            position += 2;
            continue;
        }
        character := line[position];
        if character == #char "R" || character == #char "u" || character == #char "U" || character == #char "L" {
            delimiter, after_open, is_raw_string, valid_raw_string :=
                source_policy_raw_string_start(line, position);
            if is_raw_string {
                if !valid_raw_string return false, true, offset;
                state.raw_string = true;
                state.raw_delimiter = delimiter;
                position = after_open;
                continue;
            }
        }
        if character == #char "\"" || character == #char "'" {
            state.string_quote = character;
            position += 1;
            continue;
        }
        if character == #char "_" && position + 7 <= line.count && slice(line, position, 7) == "_Pragma" {
            previous_is_identifier := position > 0
                && source_policy_identifier_char(line[position - 1]);
            next_is_identifier := position + 7 < line.count
                && source_policy_identifier_char(line[position + 7]);
            if !previous_is_identifier && !next_is_identifier
                return true, false, offset + cast(u32) position;
        }
        position += 1;
    }
    return false, false, 0;
}

source_policy_line_pragma_operators :: (
    generation: *Generator_State,
    policy_file: *C_Source_Policy_File,
    roots: *[..] string,
    line: string,
    line_offset: u32,
    has_line_ending: bool,
    state: *C_Source_Policy_Lexical_State,
    macro_name: string,
    definition_line: u32,
) -> bool {
    position: s64;
    while position < line.count {
        found, unknown, operator_offset := source_policy_line_has_pragma_operator(
            line, line_offset, has_line_ending, state, position,
        );
        if unknown {
            pragma_operator: C_Source_Policy_Operator;
            pragma_operator.offset = operator_offset;
            pragma_operator.definition_line = definition_line;
            pragma_operator.malformed = true;
            if macro_name {
                pragma_operator.macro_name = copy_operation_string(generation, macro_name);
                if !generation.success return false;
            }
            array_add(*policy_file.pragma_operators, pragma_operator);
            break;
        }
        if !found break;
        operator_position := cast(s64) operator_offset - line_offset;
        tokens: [..] Macro_Token;
        tokens.allocator = generation.allocator;
        end_position, parsed := source_policy_pragma_operand_tokens(
            line, operator_position, *tokens,
        );
        pragma_operator: C_Source_Policy_Operator;
        pragma_operator.offset = operator_offset;
        pragma_operator.definition_line = definition_line;
        pragma_operator.malformed = !parsed;
        if macro_name {
            pragma_operator.macro_name = copy_operation_string(generation, macro_name);
            if !generation.success {
                array_free(tokens);
                return false;
            }
        }
        if parsed {
            // The source buffer belongs to libclang; these operands must
            // survive the reparse used to resolve their macro dependencies.
            for * tokens {
                it.text = copy_operation_string(generation, it.text);
                if !generation.success {
                    array_free(tokens);
                    return false;
                }
            }
            pragma_operator.tokens = append_c_source_tokens(
                generation, tokens,
            );
            // Only identifier operands can require the definition index.
            for tokens if it.kind == .Identifier array_add(roots, it.text);
        }
        array_free(tokens);
        if !generation.success return false;
        array_add(*policy_file.pragma_operators, pragma_operator);
        if end_position <= operator_position
            position = operator_position + 7;
        else
            position = end_position;
    }
    return generation.success;
}

source_policy_macro_name :: (directive: string) -> string {
    position: s64;
    if source_policy_next_word(directive, *position) != "define" return "";
    while position < directive.count
        && source_policy_space_character(directive[position])
    {
        position += 1;
    }
    start := position;
    while position < directive.count && source_policy_identifier_char(directive[position])
        position += 1;
    if start == position return "";
    return slice(directive, start, position - start);
}

source_policy_add_event :: (
    policy_file: *C_Source_Policy_File,
    event: C_Source_Policy_Event,
) {
    for *policy_file.directives if it.offset == event.offset {
        duplicate := it;
        if (duplicate.fp_set & event.fp_clear) || (duplicate.fp_clear & event.fp_set) {
            duplicate.fp_unknown = true;
        }
        duplicate.fp_set |= event.fp_set;
        duplicate.fp_clear |= event.fp_clear;
        duplicate.fp_push |= event.fp_push;
        duplicate.fp_pop |= event.fp_pop;
        duplicate.fp_unknown |= event.fp_unknown;
        duplicate.charset_reset |= event.charset_reset;
        duplicate.charset_unsupported |= event.charset_unsupported;
        duplicate.charset_unknown |= event.charset_unknown;
        if duplicate.charset_reset && duplicate.charset_unsupported
            duplicate.charset_unknown = true;
        return;
    }
    array_add(*policy_file.directives, event);
    index := policy_file.directives.count - 1;
    while index > 0 && policy_file.directives[index - 1].offset > event.offset {
        policy_file.directives[index] = policy_file.directives[index - 1];
        index -= 1;
    }
    policy_file.directives[index] = event;
}

source_policy_append_ordered_event :: (
    policy_file: *C_Source_Policy_File,
    event: C_Source_Policy_Event,
) {
    // Several operators in one macro share an expansion offset but still have
    // ordered state transitions.
    array_add(*policy_file.directives, event);
    index := policy_file.directives.count - 1;
    while index > 0
        && policy_file.directives[index - 1].offset > event.offset
    {
        policy_file.directives[index] = policy_file.directives[index - 1];
        index -= 1;
    }
    policy_file.directives[index] = event;
}

source_policy_scan_file :: (
    generation: *Generator_State,
    policy_file: *C_Source_Policy_File,
    roots: *[..] string,
) -> bool {
    size: u64;
    bytes := clang_getFileContents(generation.parse.unit, policy_file.file, *size);
    if !bytes && size {
        policy_file.scan_unknown = true;
        return generation.success;
    }
    if size > cast(u64) U32_MAX {
        policy_file.scan_unknown = true;
        return generation.success;
    }
    if size >= 2 && ((bytes[0] == 0xff && bytes[1] == 0xfe)
        || (bytes[0] == 0xfe && bytes[1] == 0xff))
    {
        policy_file.scan_unknown = true;
        return generation.success;
    }
    skipped := clang_getSkippedRanges(generation.parse.unit, policy_file.file);
    if skipped {
        for index: 0..cast(s64) skipped.count - 1 {
            range := skipped.ranges[index];
            start_file: CXFile;
            end_file: CXFile;
            start_offset: u32;
            end_offset: u32;
            clang_getExpansionLocation(
                clang_getRangeStart(range), *start_file, null, null, *start_offset,
            );
            clang_getExpansionLocation(
                clang_getRangeEnd(range), *end_file, null, null, *end_offset,
            );
            if start_file != policy_file.file || end_file != policy_file.file
                || end_offset < start_offset
            {
                policy_file.scan_unknown = true;
                continue;
            }
            array_add(*policy_file.skipped_ranges, .{start_offset, end_offset});
        }
        clang_disposeSourceRangeList(skipped);
    }

    source: string;
    source.count = cast(s64) size;
    source.data = bytes;
    return source_policy_scan_text(generation, policy_file, roots, source);
}

source_policy_scan_text :: (
    generation: *Generator_State,
    policy_file: *C_Source_Policy_File,
    roots: *[..] string,
    source: string,
) -> bool {
    ranges := policy_file.skipped_ranges;
    for ranges if it_index && it.start < ranges[it_index - 1].start {
        Policy_Sort.intro_sort(ranges, source_policy_range_start);
        break;
    }
    range_index: s64;
    position: s64;
    line_number: u32 = 1;
    directive_block_comment := false;
    operator_state: C_Source_Policy_Lexical_State;
    continued_directive := false;
    continued_macro_name: string;
    continued_macro_line: u32;
    while position < source.count {
        line_start := position;
        newline := memchr(source.data + position, #char "\n", cast(u64) (source.count - position));
        has_line_ending := newline != null;
        line_end := ifx has_line_ending then newline - source.data else source.count;
        position = ifx has_line_ending then line_end + 1 else line_end;
        line: string;
        line.count = line_end - line_start;
        line.data = source.data + line_start;

        // After discarding ended intervals, the earliest remaining start
        // decides overlap. Both offsets advance monotonically through the file.
        while range_index < ranges.count && ranges[range_index].end <= line_start range_index += 1;
        skipped_line := range_index < ranges.count && ranges[range_index].start < position;
        if !continued_directive && directive_block_comment && operator_state.block_comment && has_line_ending
            && !memmem(line.data, cast(u64) line.count, "*/", 2)
        {
            line_number += 1;
            continue;
        }
        inside_line_comment := operator_state.line_comment;
        inside_literal := operator_state.string_quote != 0 || operator_state.raw_string;
        // In ordinary code a line with none of the directive, comment,
        // literal or operator introducers cannot change either lexer.
        length := cast(u64) line.count;
        if !continued_directive && !inside_line_comment && !inside_literal
            && !directive_block_comment && !operator_state.block_comment
            && !memchr(line.data, #char "/", length) && !memchr(line.data, #char "#", length)
            && !memchr(line.data, #char "\"", length) && !memchr(line.data, #char "'", length)
            && !memmem(line.data, length, "_Pragma", 7)
        {
            line_number += 1;
            continue;
        }
        directive: string;
        if !inside_line_comment && !inside_literal {
            directive = source_policy_directive_text(line, *directive_block_comment);
        }
        operator_macro_name := ifx continued_directive && continued_macro_name
            then continued_macro_name
            else ifx directive then source_policy_macro_name(directive) else "";
        operator_definition_line := ifx continued_directive && continued_macro_name
            then continued_macro_line
            else line_number;
        if !skipped_line {
            if !source_policy_line_pragma_operators(
                generation, policy_file, roots, line, cast(u32) line_start,
                has_line_ending, *operator_state, operator_macro_name,
                operator_definition_line,
            ) return false;
        }
        line_continues := has_line_ending && source_policy_line_continues(line);
        if continued_directive {
            if !line_continues {
                continued_directive = false;
                continued_macro_name = "";
            }
            line_number += 1;
            continue;
        }
        if line_continues && directive {
            directive_position: s64;
            directive_kind := source_policy_next_word(directive, *directive_position);
            if !skipped_line && directive_kind == "pragma" {
                event: C_Source_Policy_Event;
                event.offset = cast(u32) line_start;
                event.fp_unknown = true;
                event.charset_unknown = true;
                source_policy_add_event(policy_file, event);
            } else if directive_kind == "define" {
                continued_macro_name = operator_macro_name;
                continued_macro_line = line_number;
            } else {
                continued_macro_name = "";
            }
            continued_directive = true;
            line_number += 1;
            continue;
        }
        if !skipped_line && directive {
            event, has_event := source_policy_event_for_directive(directive, cast(u32) line_start);
            if has_event source_policy_add_event(policy_file, event);
        }
        line_number += 1;
    }
    return generation.success;
}

source_policy_add_include :: (
    parent: *C_Source_Policy_File,
    offset: u32,
    child: *C_Source_Policy_File,
) {
    array_add(*parent.includes, .{offset, child});
    index := parent.includes.count - 1;
    while index > 0 && parent.includes[index - 1].offset > offset {
        parent.includes[index] = parent.includes[index - 1];
        index -= 1;
    }
    parent.includes[index] = .{offset, child};
}

capture_source_execution_policy :: (
    generation: *Generator_State,
    roots: *[..] string,
) -> bool {
    if !generation.success || !generation.parse.unit return false;
    filename := operation_c_string(generation, generation.parse.main_file_name);
    if !generation.success return false;
    main_file := clang_getFile(generation.parse.unit, filename);
    if !main_file {
        report_error(generation, "Bindings_Generator: libclang could not identify the source-policy root file.");
        return false;
    }
    main := source_policy_file_for_cx_file(generation, main_file);
    if !main return false;
    main.is_main_file = true;
    if !main.occurrences main.occurrences = 1;
    inclusions := collect_clang_observations(generation, Clang_Inclusion, generation.parse.unit, collect_inclusion);
    defer free(inclusions.data, generation.allocator);
    if !generation.success return false;
    for inclusion: inclusions {
        if !inclusion.file continue;
        // The parentless main file is the root counted above, not a second
        // inclusion. A real include of that same file still counts.
        if !inclusion.has_parent && inclusion.file == main_file continue;
        child := source_policy_file_for_cx_file(generation, inclusion.file);
        if !child return false;
        if child.occurrences < U32_MAX child.occurrences += 1;
        else child.parent_ambiguous = true;
        if !inclusion.has_parent {
            child.parent_ambiguous = true;
            continue;
        }
        parent_file: CXFile;
        parent_offset: u32;
        clang_getExpansionLocation(inclusion.location, *parent_file, null, null, *parent_offset);
        if !parent_file continue;
        parent := source_policy_file_for_cx_file(generation, parent_file);
        if !parent return false;
        if child.has_parent {
            if child.parent_policy_file != parent || child.parent_offset != parent_offset
                child.parent_ambiguous = true;
        } else {
            child.parent_policy_file = parent;
            child.parent_offset = parent_offset;
            child.has_parent = true;
        }
        source_policy_add_include(parent, parent_offset, child);
    }
    // File registration preserves first-encounter order. Scan each unique
    // buffer once outside the native inclusion callback, before reparsing.
    for generation.parse.source_policy_files {
        if !source_policy_scan_file(generation, it, roots) return false;
        if !it.is_main_file && !it.occurrences it.scan_unknown = true;
    }
    return generation.success;
}

source_policy_rebind_files :: (generation: *Generator_State) -> bool {
    if !generation.success || !generation.parse.unit return false;
    // Reparse invalidates source locations; rebuild CXFile lookup keys from the
    // retained file names while inclusion edges stay attached to their owners.
    dispose_address_map(*generation.parse.source_policy_by_file);
    generation.parse.source_policy_by_file.allocator = generation.allocator;
    for policy_file: generation.parse.source_policy_files {
        filename := operation_c_string(generation, policy_file.name);
        if !generation.success return false;
        file := clang_getFile(generation.parse.unit, filename);
        if !file {
            report_error(
                generation,
                "Bindings_Generator: libclang lost source-policy file % after reparsing.",
                policy_file.name,
            );
            return false;
        }
        policy_file.file = file;
        if !map_set(
            *generation.parse.source_policy_by_file,
            cast(*void) file,
            policy_file,
        ) {
            report_error(generation, "Bindings_Generator: could not rebind source-policy files after reparsing.");
            return false;
        }
    }
    return generation.success;
}

source_policy_resolve_pragma_operators :: (
    generation: *Generator_State,
) -> bool {
    for policy_file: generation.parse.source_policy_files {
        for pragma_operator: policy_file.pragma_operators {
            event: C_Source_Policy_Event;
            relevant := true;
            if pragma_operator.malformed {
                event = source_policy_unknown_event(pragma_operator.offset);
            } else {
                tokens := c_source_token_range_view(
                    generation, pragma_operator.tokens,
                );
                if !generation.success return false;
                event, relevant = source_policy_pragma_event_for_tokens(
                    generation, tokens,
                );
            }
            if !generation.success return false;
            if !relevant continue;
            event.offset = pragma_operator.offset;
            if pragma_operator.macro_name {
                array_add(*policy_file.pragma_macros, .{
                    pragma_operator.macro_name, pragma_operator.definition_line, event,
                });
            } else {
                source_policy_add_event(policy_file, event);
            }
        }
    }
    return generation.success;
}

source_policy_apply_expanded_pragma :: (
    generation: *Generator_State,
    expansion: CXCursor,
) -> bool {
    expansion_file: CXFile;
    expansion_offset: u32;
    clang_getExpansionLocation(
        clang_getCursorLocation(expansion),
        *expansion_file,
        null,
        null,
        *expansion_offset,
    );
    if !expansion_file return true;
    expansion_policy := cast(*C_Source_Policy_File) map_find(
        *generation.parse.source_policy_by_file,
        cast(*void) expansion_file,
    );
    if !expansion_policy return true;

    definition := clang_getCursorReferenced(expansion);
    if is_null_cursor(definition) {
        // libclang also reports a directly spelled _Pragma as a macro
        // expansion with no definition. Its operand has already been
        // resolved (or marked unknown) at this exact source position.
        operators := expansion_policy.pragma_operators;
        low: s64;
        high := operators.count;
        while low < high {
            mid := low + (high - low) / 2;
            if operators[mid].offset < expansion_offset low = mid + 1;
            else high = mid;
        }
        if low < operators.count && operators[low].offset == expansion_offset && !operators[low].macro_name {
            spelling := clang_getCursorSpelling(expansion);
            defer clang_disposeString(spelling);
            if to_string(clang_getCString(spelling)) == "_Pragma" return true;
        }
        source_policy_add_event(
            expansion_policy, source_policy_unknown_event(expansion_offset),
        );
        return generation.success;
    }
    definition_file: CXFile;
    line: u32;
    clang_getExpansionLocation(
        clang_getCursorLocation(definition), *definition_file, *line, null, null,
    );
    definition_policy := cast(*C_Source_Policy_File) map_find(
        *generation.parse.source_policy_by_file,
        cast(*void) definition_file,
    );
    if definition_policy && !definition_policy.scan_unknown && !definition_policy.pragma_macros.count
        return true;
    // The spelling only participates in comparisons, never in the saved event.
    spelling := clang_getCursorSpelling(definition);
    defer clang_disposeString(spelling);
    name := to_string(clang_getCString(spelling));
    if !definition_policy || definition_policy.scan_unknown {
        if !begins_with(name, "__") {
            source_policy_add_event(
                expansion_policy, source_policy_unknown_event(expansion_offset),
            );
        }
        return generation.success;
    }
    for pragma: definition_policy.pragma_macros {
        if pragma.name != name || pragma.definition_line != line continue;
        event := pragma.event;
        event.offset = expansion_offset;
        source_policy_append_ordered_event(expansion_policy, event);
    }
    return generation.success;
}

source_policy_mark_expanded_pragma_macros :: (
    generation: *Generator_State,
    root: CXCursor,
) -> bool {
    expansions := collect_clang_observations(generation, CXCursor, root, collect_macro_expansion);
    defer free(expansions.data, generation.allocator);
    for expansion: expansions {
        if !source_policy_apply_expanded_pragma(generation, expansion) return false;
    }
    return generation.success;
}

source_policy_state_at_file :: (
    generation: *Generator_State,
    policy_file: *C_Source_Policy_File,
    offset: u32,
) -> C_Source_Policy_State {
    unknown: C_Source_Policy_State;
    unknown.fp_unknown = true;
    unknown.charset_unknown = true;
    if !generation.success || !policy_file || policy_file.scan_unknown return unknown;
    if policy_file.occurrences != 1 || policy_file.parent_ambiguous return unknown;
    state: C_Source_Policy_State;
    if policy_file.has_parent {
        parent := policy_file.parent_policy_file;
        if !parent return unknown;
        // All expansion events are settled before declaration queries. A
        // uniquely included header has one entry policy, even when queries
        // within the header arrive in arbitrary offset order.
        if !policy_file.has_inherited_policy {
            policy_file.inherited_policy = source_policy_state_at_file(
                generation, parent, policy_file.parent_offset,
            );
            policy_file.has_inherited_policy = true;
        }
        state = policy_file.inherited_policy;
    } else if !policy_file.is_main_file {
        return unknown;
    }
    if !policy_file.directives.count && !policy_file.includes.count return state;
    return source_policy_apply_file(generation, policy_file, offset, state);
}

source_policy_apply_file :: (
    generation: *Generator_State,
    policy_file: *C_Source_Policy_File,
    offset: u32,
    state: C_Source_Policy_State,
    canonical := true,
) -> C_Source_Policy_State {
    if !generation.success || !policy_file || policy_file.scan_unknown
        || policy_file.occurrences != 1 || policy_file.parent_ambiguous
    {
        return .{fp_unknown = true, charset_unknown = true};
    }
    if !policy_file.directives.count && !policy_file.includes.count return state;

    // Extend only as far as requested. Entry zero precedes all events; each
    // later entry consumes one include or directive. Earlier queries search
    // the recorded prefix without disturbing its push/pop stack.
    temporary: [..] C_Source_Policy_Prefix;
    defer array_free(temporary);
    history := ifx canonical then *policy_file.history else *temporary;
    if !history.count {
        history.allocator = generation.allocator;
        array_add(history, .{state = state});
    }
    last := history.count - 1;
    if last && history.data[last].offset >= offset {
        low: s64;
        high := last;
        while low + 1 < high {
            middle := low + (high - low) / 2;
            if history.data[middle].offset < offset low = middle;
            else high = middle;
        }
        return history.data[low].state;
    }
    state = history.data[last].state;
    saved := history.data[last].saved;
    include_index := history.data[last].includes;
    directive_index := last - include_index;
    while directive_index < policy_file.directives.count
        || include_index < policy_file.includes.count
    {
        directive_offset := ifx directive_index < policy_file.directives.count
            then policy_file.directives[directive_index].offset else U32_MAX;
        include_offset := ifx include_index < policy_file.includes.count
            then policy_file.includes[include_index].offset else U32_MAX;
        if include_offset < directive_offset && include_offset < offset {
            // A direct child query inherits strictly before its include.
            // During replay, same-offset directives and earlier includes
            // have already run. Keep that alternate entry path private.
            unique_entry := canonical && (history.count == 1 || history.data[history.count - 1].offset != include_offset);
            child_state := source_policy_apply_file(
                generation,
                policy_file.includes[include_index].child,
                U32_MAX,
                state, unique_entry,
            );
            if saved child_state.fp_unknown = true;
            state = child_state;
            include_index += 1;
            array_add(history, .{include_offset, state, saved, include_index});
            continue;
        }
        if directive_offset < offset {
            event := policy_file.directives[directive_index];
            // One-based links to pre-push snapshots survive history growth.
            if event.fp_push saved = history.count;
            if event.fp_pop {
                if saved {
                    previous := history.data[saved - 1];
                    saved = previous.saved;
                    state.fp_flags = previous.state.fp_flags;
                    state.fp_unknown = previous.state.fp_unknown;
                } else {
                    state.fp_unknown = true;
                }
            }
            state.fp_flags |= event.fp_set;
            state.fp_flags &= ~event.fp_clear;
            state.fp_unknown |= event.fp_unknown;
            if event.charset_reset {
                state.charset_unsupported = false;
                state.charset_unknown = false;
                state.charset_utf8_override = true;
            }
            state.charset_unsupported |= event.charset_unsupported;
            if event.charset_unsupported state.charset_utf8_override = false;
            state.charset_unknown |= event.charset_unknown;
            directive_index += 1;
            array_add(history, .{directive_offset, state, saved, include_index});
            continue;
        }
        break;
    }
    if offset == U32_MAX && saved state.fp_unknown = true;
    return state;
}

file_name_of :: (generation: *Generator_State, file: CXFile) -> string {
    if !generation.success return "";
    if !file return "";
    return take_operation_string(generation, clang_getFileName(file));
}

visit_parsed_sources :: (generation: *Generator_State, unit: CXTranslationUnit, synthetic_name: *u8) -> bool {
    if !generation.success return false;
    if !generation.generator.options.parsed_source_visitor return true;
    synthetic_file := clang_getFile(unit, synthetic_name);
    if !synthetic_file {
        report_error(generation, "Bindings_Generator: could not identify its synthetic translation unit.");
        return false;
    }
    inclusions := collect_clang_observations(generation, Clang_Inclusion, unit, collect_inclusion);
    defer free(inclusions.data, generation.allocator);
    for inclusion: inclusions {
        // The unsaved wrapper can embed scratch paths. Retain the files it
        // actually selects, including force-included headers.
        if inclusion.file == synthetic_file continue;
        filename := file_name_of(generation, inclusion.file);
        if !generation.success return false;
        size: u64;
        bytes := clang_getFileContents(unit, inclusion.file, *size);
        if !filename || (!bytes && size) || size > cast(u64) S64_MAX {
            report_error(generation, "Bindings_Generator: could not retain parsed source bytes.");
            return false;
        }
        contents: string;
        contents.data = bytes;
        contents.count = cast(s64) size;
        callback_context := context;
        push_context callback_context {
            if !generation.generator.options.parsed_source_visitor(
                filename, contents, generation.generator.options.parsed_source_data,
            ) {
                report_error(generation, "Bindings_Generator: parsed source visitor refused generation.");
                return false;
            }
        }
    }
    return generation.success;
}

// True for cursors whose declarations belong in the output.
is_user_cursor :: (generation: *Generator_State, candidate: CXCursor) -> bool {
    if !generation.success return false;
    where := clang_getCursorLocation(candidate);
    if !clang_Location_isInSystemHeader(where) return !is_synthetic_helper_cursor(generation, candidate);
    fragments := generation.generator.options.path_fragments_to_treat_as_non_system_paths;
    if !fragments.count return false;
    file: CXFile;
    line: u32;
    column: u32;
    offset: u32;
    clang_getExpansionLocation(where, *file, *line, *column, *offset);
    name := file_name_of(generation, file);
    if !generation.success return false;
    for fragments if contains(name, it) return true;
    return false;
}

begin_declaration :: (
    generation: *Generator_State, decl: *Declaration, cursor: CXCursor,
    kind: C_Kind, name: string, with_initializer := false,
) -> *Declaration_Info {
    if !generation.success return null;
    decl.kind = kind;
    decl.name = name;
    decl.output_name = name;
    // The declaration starts at the extent, but source policy and diagnostics
    // use the actual cursor (which may be on a later line).
    position := cursor_position(cursor);
    where, end_line := location_of(cursor, *position);
    decl.location = where;
    info := register_declaration(generation, decl);
    if !info return null;
    info.start_line = where.line;
    info.end_line = end_line;
    info.source_index = generation.parse.source_counter;
    generation.parse.source_counter += 1;
    // An initializer owns its expression context. Effective macros already
    // carry their definition context; parse_macro installs it with the tokens.
    if kind != .MACRO_DEFINITION {
        if !with_initializer || !capture_source_initializer(generation, decl, cursor) {
            if !generation.success return null;
            info.source_context = source_context_for_cursor(generation, cursor, known_position = *position);
        }
    }
    if !generation.success return null;
    if generation.generator.options.try_to_preserve_comments {
        raw := clang_Cursor_getRawCommentText(cursor);
        defer clang_disposeString(raw);
        text := to_string(clang_getCString(raw));
        if text {
            range := clang_Cursor_getCommentRange(cursor);
            file: CXFile;
            first: u32;
            column: u32;
            offset: u32;
            clang_getExpansionLocation(clang_getRangeStart(range), *file, *first, *column, *offset);
            // A comment belongs to the declaration it precedes or trails.
            // libclang may also offer one to a declaration it sits inside,
            // or to several that follow it; the first eligible one keeps it.
            if first >= info.start_line && first != info.end_line return info;
            // A counted, padding-free key; the map borrows its operation-owned copy.
            location: [2]u64;
            location[0] = cast(u64) file;
            location[1] = offset;
            key: string = .{size_of(type_of(location)), cast(*u8) *location};
            if !map_contains(*generation.parse.claimed_comments, key) {
                owned_key := copy_operation_string(generation, key);
                if !generation.success return null;
                if !map_set(*generation.parse.claimed_comments, owned_key, null) {
                    report_error(generation, "Bindings_Generator: could not store a comment location.");
                    return null;
                }
                decl.comment.text = clean_comment(generation, text);
                if !generation.success return null;
                if first < info.start_line info.start_line = first;
            }
        }
    }
    return info;
}

// Consume one LF-delimited line. A final separator leaves one empty line.
comment_line :: (text: *string) -> string, bool {
    if !text.count return "", false;
    newline := memchr(text.data, #char "\n", cast(u64) text.count);
    if !newline return text.*, false;
    line: string = .{newline - text.data, text.data};
    text.data = newline + 1;
    text.count -= line.count + 1;
    return line, true;
}

// Trimming can only shorten the borrowed clang text. Write once into graph
// storage and register only the initialized bytes for subsequent visitor edits.
clean_comment :: (generation: *Generator_State, text: string) -> string {
    if !generation.success || !text return "";
    result: string;
    result.data = cast(*u8) alloc(text.count, generation.allocator);
    if !result.data {
        report_error(generation, "Bindings_Generator: could not allocate graph comment text.");
        return "";
    }
    while true {
        line, more := comment_line(*text);
        line = trim_right(line, "\r\t ");
        if result.count line = trim_left(line, "\t ");
        if line.count memcpy(result.data + result.count, line.data, line.count);
        result.count += line.count;
        if !more break;
        result.data[result.count] = #char "\n";
        result.count += 1;
    }
    if !result.count || !retain_new_graph_string(generation, result) {
        free(result.data, generation.allocator);
        return "";
    }
    return result;
}

place :: (generation: *Generator_State, decl: *Declaration, parent: *Declaration) {
    if !generation.success || !decl return;
    state := *generation.parse;
    if map_contains(*state.placed, decl) return;
    if !map_set(*state.placed, decl, decl) {
        report_error(generation, "Bindings_Generator: could not store declaration placement.");
        return;
    }
    if decl.name && !find_by_c_name(generation, decl.name) && !map_set(*state.by_c_name, decl.name, decl) {
        report_error(generation, "Bindings_Generator: could not store a declaration name.");
        return;
    }
    decl.parent = parent;
    if parent && parent.kind == .NAMESPACE {
        namespace := cast(*Namespace) parent;
        if !add_graph_items(generation, *namespace.declarations, decl) return;
    } else {
        if !add_graph_items(generation, *generation.generator.global_scope.members, decl) return;
    }
}

parse_scope_children :: (generation: *Generator_State, children: [] CXCursor, namespace: *Declaration) {
    if !generation.success return;
    for cursor: children {
        if !generation.success return;
        kind := cursor.kind;
        if kind == .LinkageSpec {
            parse_scope_children(generation, children_of(generation, cursor), namespace);
            if !generation.success return;
            continue;
        }
        if kind == .MacroDefinition || kind == .MacroExpansion || kind == .InclusionDirective continue;
        if !is_user_cursor(generation, cursor) continue;

        if kind == {
            case .StructDecl; #through;
            case .UnionDecl;  #through;
            case .ClassDecl;
                record := get_record(generation, cursor);
                if !generation.success return;
                if !record continue;
                definition := clang_getCursorDefinition(cursor);
                if clang_isCursorDefinition(cursor) || is_null_cursor(definition) || !is_user_cursor(generation, definition) {
                    if !(record.decl_flags & .IS_ANONYMOUS) place(generation, cast(*Declaration) record, namespace);
                    else place_anonymous_top_level(generation, record, namespace);
                    if !generation.success return;
                }

            case .EnumDecl;
                e := get_enum(generation, cursor);
                if !generation.success return;
                if !e continue;
                if clang_isCursorDefinition(cursor) place(generation, cast(*Declaration) e, namespace);
                if !generation.success return;

            case .TypedefDecl; #through;
            case .TypeAliasDecl;
                typedef := get_typedef(generation, cursor);
                if !generation.success return;
                if typedef place(generation, cast(*Declaration) typedef, namespace);
                if !generation.success return;

            case .FunctionDecl;
                function := get_function(generation, cursor, null);
                if !generation.success return;
                if function place(generation, cast(*Declaration) function, namespace);
                if !generation.success return;

            case .VarDecl;
                variable := get_global_variable(generation, cursor);
                if !generation.success return;
                if variable place(generation, variable, namespace);
                if !generation.success return;

            case .Namespace;
                name := cursor_spelling(generation, cursor);
                if !generation.success return;
                target := namespace;
                if !array_find(generation.generator.options.flatten_namespaces, name) {
                    usr := cursor_usr(generation, cursor);
                    if !generation.success return;
                    existing := find_by_usr(generation, usr);
                    if existing {
                        target = existing;
                    } else {
                        ns := new_graph_object(generation, Namespace);
                        if !ns return;
                        begin_declaration(generation, cast(*Declaration) ns, cursor, .NAMESPACE, name);
                        if !generation.success return;
                        if !map_set(*generation.parse.by_usr, usr, cast(*Declaration) ns) {
                            report_error(generation, "Bindings_Generator: could not store a namespace identity.");
                            return;
                        }
                        place(generation, cast(*Declaration) ns, namespace);
                        if !generation.success return;
                        target = ns;
                    }
                }
                parse_scope_children(generation, children_of(generation, cursor), target);
                if !generation.success return;

            case;
                // Templates, using-declarations, static asserts and the like
                // have no C ABI form.
        }
    }
}

// An anonymous record at file scope with no typedef naming it: C++ allows
// `static union { ... };` and C an unnamed struct whose fields are never
// reachable. Neither has a usable Jai form.
place_anonymous_top_level :: (generation: *Generator_State, record: *Struct, namespace: *Declaration) {
    if !generation.success return;
    report_unsupported(generation, "Skipping anonymous % at file scope.", ifx record.flags & .IS_UNION then "union" else "struct");
}

is_anonymous_spelling :: (name: string) -> bool {
    return !name || contains(name, "(anonymous") || contains(name, "(unnamed");
}

get_record :: (generation: *Generator_State, cursor: CXCursor) -> *Struct {
    if !generation.success return null;
    state := *generation.parse;
    usr := record_key(generation, cursor);
    if !generation.success return null;
    existing := find_by_usr(generation, usr);
    if existing return cast(*Struct) existing;

    definition := clang_getCursorDefinition(cursor);
    source := ifx is_null_cursor(definition) then clang_getCanonicalCursor(cursor) else definition;

    record := new_graph_object(generation, Struct);
    if !record return null;
    name := cursor_spelling(generation, source);
    if !generation.success return null;
    anonymous := is_anonymous_spelling(name) || clang_Cursor_isAnonymous(source);
    if anonymous name = "";
    record_info := begin_declaration(generation, cast(*Declaration) record, source, .STRUCT, name);
    if !record_info return null;
    if anonymous record.decl_flags |= .IS_ANONYMOUS;
    kind := source.kind;
    if kind == .UnionDecl record.flags |= .IS_UNION;
    if kind == .ClassDecl record.flags |= .IS_CLASS;
    if !map_set(*state.by_usr, usr, cast(*Declaration) record) {
        report_error(generation, "Bindings_Generator: could not store a record identity.");
        return null;
    }

    self_type := new_graph_object(generation, CType);
    if !self_type return null;
    self_type.type_of_struct = record;
    record.type = self_type;
    record_info.source_record_flags = record.flags;
    record_info.has_source_record_flags = true;

    if is_null_cursor(definition) {
        capture_source_type_identity(
            generation, record_info, clang_getCursorType(source),
        );
        record_info.source_type_graph = record.type;
        record.decl_flags |= .IS_FORWARD_DECLARATION;
        return record;
    }

    // Capture physical emptiness on the definition, before a visitor can
    // remove fields or bases. Methods and static members are not subobjects.
    empty_cpp_record := state.cxx_input;
    type := clang_getCursorType(definition);
    self_type.size      = clang_Type_getSizeOf(type);
    self_type.alignment = clang_Type_getAlignOf(type);
    capture_source_type_facts(generation, record_info, type, record.type);
    if !generation.success return null;
    members := children_of(generation, definition);
    if state.cxx_input && !cpp_record_has_value_abi(generation, kind, type, members) {
        // Keep layout and pointer identity without admitting by-value calls.
        if !mark_unsupported_form(generation, self_type, type) return null;
    }

    for child: members {
        if !generation.success return null;
        child_kind := child.kind;
        if child_kind == {
            case .FieldDecl;
                empty_cpp_record = false;
                field := new_graph_object(generation, Declaration);
                if !field return null;
                bit_field := clang_Cursor_isBitField(child) != 0;
                info := begin_declaration(generation, field, child, .DECLARATION, cursor_spelling(generation, child),
                    with_initializer = generation.parse.cxx_input && !bit_field);
                if !info return null;
                field.parent = cast(*Declaration) record;
                source_type := clang_getCursorType(child);
                field.type = convert_type(generation, source_type, .FIELD);
                if !generation.success return null;
                name_function_parameters(generation, child, field.type);
                if !generation.success return null;
                capture_source_type_facts(generation, info, source_type, field.type);
                if !generation.success return null;
                info.offset_in_bits = clang_Cursor_getOffsetOfField(child);
                if bit_field info.bit_width = clang_getFieldDeclBitWidth(child);
                if !generation.success return null;
                if !add_graph_items(generation, *record.declarations, field) return null;

            case .StructDecl; #through;
            case .UnionDecl;  #through;
            case .ClassDecl;
                nested := get_record(generation, child);
                if !generation.success return null;
                if nested && clang_Cursor_isAnonymousRecordDecl(child) {
                    empty_cpp_record = false;
                    // A member-less anonymous record contributes its fields
                    // to the enclosing one, and prints inline.
                    nested.parent = cast(*Declaration) record;
                    info := register_declaration(generation, cast(*Declaration) nested);
                    if !generation.success return null;
                    if !info return null;
                    info.offset_in_bits = anonymous_record_offset(generation, definition, child);
                    if !generation.success return null;
                    if !add_graph_items(generation, *record.declarations, cast(*Declaration) nested) return null;
                } else if nested && !(nested.decl_flags & .IS_ANONYMOUS) {
                    info_of(generation, cast(*Declaration) nested).flattened_tag = true;
                    place(generation, cast(*Declaration) nested, null);
                    if !generation.success return null;
                }

            case .EnumDecl;
                nested := get_enum(generation, child);
                if !generation.success return null;
                if nested {
                    info_of(generation, cast(*Declaration) nested).flattened_tag = true;
                    place(generation, cast(*Declaration) nested, null);
                }
                if !generation.success return null;

            case .PackedAttr;
                record.flags |= .IS_PACKED;

            case .CXXBaseSpecifier;
                empty_cpp_record = false;
                base_type := convert_type(generation, clang_getCursorType(child), .FIELD);
                if !generation.success return null;
                if base_type.type_of_struct {
                    if !add_graph_items(generation, *record.parents, cast(*Declaration) base_type.type_of_struct) return null;
                } else if base_type.type_of_typedef {
                    if !add_graph_items(generation, *record.parents, cast(*Declaration) base_type.type_of_typedef) return null;
                }

            case .CXXMethod; #through;
            case .Constructor; #through;
            case .Destructor;
                method := get_function(generation, child, record);
                if !generation.success return null;
                if method {
                    method.parent = cast(*Declaration) record;
                    if !configure_cpp_method(generation, record, method, child, child_kind) return null;
                    if !add_graph_items(generation, *record.declarations, cast(*Declaration) method) return null;
                    if method.decl_flags & .IS_VIRTUAL if !add_graph_items(generation, *record.virtual_functions, method) return null;
                }

            case .VarDecl;
                // A C++ static data member lives outside the object.
                variable := get_global_variable(generation, child);
                if !generation.success return null;
                if variable {
                    variable.parent = cast(*Declaration) record;
                    if !add_graph_items(generation, *record.declarations, variable) return null;
                }
        }
    }
    if !generation.success return null;
    record_info.source_record_flags = record.flags;
    record_info.source_record_member_count = record.declarations.count;
    record_info.source_empty_cpp_record = empty_cpp_record && !self_type.unsupported_spelling;
    return record;
}

// For Linux x64's C++ ABI a direct non-virtual instance call with a scalar
// result has an ordinary C-shaped signature with a leading receiver pointer.
// Do not pretend this implements virtual dispatch, C++ object lifetimes, or
// an ABI that returns aggregates through a different hidden argument path.
configure_cpp_method :: (
    generation: *Generator_State, record: *Struct, method: *Function,
    cursor: CXCursor, kind: CXCursorKind,
) -> bool {
    reason: string;
    if kind != .CXXMethod reason = "C++ constructors and destructors need an object-lifetime binding";
    else if clang_getCXXAccessSpecifier(cursor) != .Public reason = "it is not public";
    else if method.decl_flags & .IS_VIRTUAL reason = "virtual method dispatch is not emitted";
    else if record.decl_flags & .IS_ANONYMOUS reason = "its receiver type is anonymous";
    else if !method.name || begins_with(method.name, "operator") reason = "C++ operator names need a custom binding";

    type := method.type.type_of_function;
    if !reason && !(method.decl_flags & .IS_STATIC) {
        options := *generation.generator.options;
        result := type.return_type;
        if options.os != .LINUX || options.cpu != .X64 || !begins_with(method.foreign_name, "_Z")
            reason = "its instance calling convention is not supported (requires Linux x64 Itanium C++ ABI)";
        else if result != generation.generator.type_def_void && result != generation.generator.type_def_bool
            && !result.number_flags && !result.pointer_to
            reason = "its instance return type is not a direct scalar or pointer";
    }
    if reason {
        report_unsupported(generation, "Skipping C++ member %::%: %.", record.name, method.name, reason);
        method.decl_flags |= .OMIT_FROM_OUTPUT;
        return true;
    }
    method.output_name = safe_identifier(generation, method.name);
    if method.decl_flags & .IS_STATIC return generation.success;

    receiver := new_graph_object(generation, Declaration);
    pointer := new_graph_object(generation, CType);
    if !receiver || !pointer return false;
    pointer.pointer_to = record.type;
    pointer.size = cast(s64) generation.c_integer_profile.pointer_width / 8;
    pointer.alignment = generation.c_integer_profile.pointer_alignment;
    receiver.kind = .DECLARATION;
    receiver.parent = cast(*Declaration) method;
    receiver.name = "__receiver";
    receiver.output_name = receiver.name;
    receiver.type = pointer;
    // Double-underscore identifiers are reserved to the C++ implementation.
    last := type.arguments.count;
    if !add_graph_items(generation, *type.arguments, receiver) return false;
    for < i: 1..last type.arguments[i] = type.arguments[i - 1];
    type.arguments[0] = receiver;
    return generation.success;
}

get_enum :: (generation: *Generator_State, cursor: CXCursor) -> *Enum {
    if !generation.success return null;
    state := *generation.parse;
    usr := cursor_usr(generation, cursor);
    if !generation.success return null;
    existing := find_by_usr(generation, usr);
    if existing return cast(*Enum) existing;

    definition := clang_getCursorDefinition(cursor);
    source := ifx is_null_cursor(definition) then clang_getCanonicalCursor(cursor) else definition;

    e := new_graph_object(generation, Enum);
    if !e return null;
    name := cursor_spelling(generation, source);
    if !generation.success return null;
    anonymous := is_anonymous_spelling(name);
    if anonymous name = "";
    enum_info := begin_declaration(generation, cast(*Declaration) e, source, .ENUM, name);
    if !enum_info return null;
    if anonymous e.flags |= .IS_ANONYMOUS;
    if generation.generator.options.mimic_spacing_flags & .ENUM e.flags |= .MIMIC_SPACING;
    if !map_set(*state.by_usr, usr, cast(*Declaration) e) {
        report_error(generation, "Bindings_Generator: could not store an enum identity.");
        return null;
    }

    integer_type := clang_getEnumDeclIntegerType(source);
    e.type = convert_type(generation, integer_type, .FIELD);
    if !generation.success return null;
    capture_source_type_identity(
        generation, enum_info, clang_getCursorType(source),
    );
    enum_info.source_type_graph = e.type;
    // A named typedef preserves its spelling, not the primitive number flags.
    // Decimal output follows the backing signedness, not the member's C rank.
    unsigned := !(e.type.number_flags & .SIGNED);
    if e.type.type_of_typedef {
        backing, valid := c_integer_type_from_cx(generation, clang_getCanonicalType(integer_type));
        if !generation.success return null;
        if valid unsigned = !backing.is_signed;
    }
    if unsigned e.flags |= .IS_UNSIGNED;

    // C may give individual constants primitive types. Only enum-typed
    // constants share the declaration's type, completed after the last value.
    shared_type: C_Integer_Type;
    for child: children_of(generation, source) {
        if !generation.success return null;
        if child.kind != .EnumConstantDecl continue;
        value := new_graph_object(generation, Declaration);
        if !value return null;
        info := begin_declaration(generation, value, child, .DECLARATION, cursor_spelling(generation, child),
            with_initializer = true);
        if !info return null;
        value.parent = cast(*Declaration) e;
        value.type = e.type;
        literal := new_graph_object(generation, Literal);
        if !literal return null;
        literal.literal_kind = .INTEGER;
        source_type := clang_getCursorType(child);
        member_type := shared_type;
        if source_type.kind != .Enum || !shared_type.enum_owner {
            valid: bool;
            member_type, valid = c_integer_type_from_cx(generation, source_type);
            if !generation.success return null;
            if !valid {
                report_error(generation, "Bindings_Generator: enum member % has no admitted C integer type.", value.name);
                return null;
            }
            if member_type.enum_owner == e shared_type = member_type;
        }
        member_value: C_Integer_Value;
        member_value.type = member_type;
        if member_type.is_signed member_value.bits = cast,no_check(u64) clang_getEnumConstantDeclValue(child);
        else member_value.bits = clang_getEnumConstantDeclUnsignedValue(child);
        literal_value := member_value;
        literal_value.type.enum_owner = null;
        literal_value.type.enum_scoped = false;
        literal_value.type.enum_fixed = false;
        literal_value.type.has_enum_promotion = false;
        raw := c_integer_jai_expression(generation, literal_value);
        if !set_graph_raw_value(generation, literal, raw) return null;
        value.expression = literal;
        info.has_enum_constant = true;
        info.enum_source_cursor = child;
        info.enum_constant = c_integer_normalize(member_value);
        // The formatter's private text stays independent of visitor edits.
        info.enum_preview = raw;
        if !add_graph_items(generation, *e.enumerates, value) return null;
        if !map_set(*state.by_c_name, value.name, value) {
            report_error(generation, "Bindings_Generator: could not store an enum value name.");
            return null;
        }
        member_usr := cursor_usr(generation, child);
        if !generation.success return null;
        if !map_set(*state.by_usr, member_usr, value) {
            report_error(generation, "Bindings_Generator: could not store an enum value identity.");
            return null;
        }
    }
    if !generation.success return null;
    // Only unfixed C++ promotion depends on the complete range. The public
    // preview uses the backing integer and never needs to be formatted again.
    if shared_type.enum_owner && state.cxx_input && !shared_type.enum_fixed {
        set_enum_promotion_type(generation, *shared_type);
        for value: e.enumerates {
            info := info_of(generation, value);
            if info.enum_constant.type.enum_owner == e info.enum_constant.type = shared_type;
        }
    }
    return e;
}

capture_typedef_alignment :: (info: *Declaration_Info, declared: CXType) -> s64 {
    alignment := clang_Type_getAlignOf(declared);
    if alignment <= 0 || (info.source_type_graph && info.source_type_graph.alignment == alignment) return alignment;
    // Reference and function aliases can have different graph geometry for
    // legitimate reasons. Diagnose only alignment added by the C typedef.
    canonical := clang_Type_getAlignOf(clang_getCanonicalType(declared));
    if canonical > 0 && canonical != alignment info.typedef_alignment = alignment;
    return alignment;
}

// Libclang handoffs inside a visitor pass invalidate the interpreter's
// observation of the public graph. Keep only source facts here: target
// policy and canonical Jai types are still read at the actual omission.
capture_typedef_source :: (info: *Declaration_Info) {
    info.source_alignment = capture_typedef_alignment(info, info.source_type);
    if !info.has_source_type return;
    type := clang_getCanonicalType(info.source_type);
    if type.kind == .Pointer {
        callable := clang_getPointeeType(type);
        if !info.typedef_alignment && callable.kind == .FunctionProto && clang_isFunctionTypeVariadic(callable) == 0
            info.typedef_callback = clang_getFunctionTypeCallingConv(callable);
        return;
    }
    integer, valid := c_primitive_integer_type(type, clang_Type_getSizeOf(info.source_type));
    if valid && integer.rank != .BOOL info.typedef_integer = c_integer_number_flags(integer);
}

get_typedef :: (generation: *Generator_State, cursor: CXCursor) -> *Typedef {
    if !generation.success return null;
    state := *generation.parse;
    usr := cursor_usr(generation, cursor);
    if !generation.success return null;
    existing := find_by_usr(generation, usr);
    if existing {
        // A typedef that only names a record or enum resolves to that.
        if existing.kind != .TYPEDEF return null;
        return cast(*Typedef) existing;
    }

    name := cursor_spelling(generation, cursor);
    if !generation.success return null;
    underlying := clang_getTypedefDeclUnderlyingType(cursor);

    // `typedef struct { ... } Name;` and `typedef struct Name Name;` both
    // leave the record carrying the typedef's name; the typedef adds nothing.
    target_cursor := clang_getTypeDeclaration(strip_elaboration(underlying));
    target_kind := target_cursor.kind;
    if target_kind == .StructDecl || target_kind == .UnionDecl || target_kind == .ClassDecl || target_kind == .EnumDecl {
        target: *Declaration;
        if target_kind == .EnumDecl target = cast(*Declaration) get_enum(generation, target_cursor);
        else                        target = cast(*Declaration) get_record(generation, target_cursor);
        if !generation.success return null;
        // A callback in the record can name this typedef before the outer
        // visit returns. Keep that identity: its users already point at it.
        existing = find_by_usr(generation, usr);
        if existing {
            if existing.kind != .TYPEDEF return null;
            return cast(*Typedef) existing;
        }
        if target {
            if !target.name || target.name == name {
                if !target.name {
                    target.name = name;
                    target.output_name = name;
                    target.decl_flags &= ~.IS_ANONYMOUS;
                    if target.kind == .ENUM {
                        target_enum := cast(*Enum) target;
                        target_enum.flags &= ~.IS_ANONYMOUS;
                    }
                }
                if !map_set(*state.by_usr, usr, cast(*Declaration) target) {
                    report_error(generation, "Bindings_Generator: could not store a typedef identity.");
                    return null;
                }
                capture_typedef_alignment(info_of(generation, target), clang_getCursorType(cursor));
                // The record prints where the typedef stands when it was
                // declared anonymously inside it.
                return null;
            }
        }
    }

    typedef := new_graph_object(generation, Typedef);
    if !typedef return null;
    info := begin_declaration(generation, cast(*Declaration) typedef, cursor, .TYPEDEF, name);
    if !info return null;
    if !map_set(*state.by_usr, usr, cast(*Declaration) typedef) {
        report_error(generation, "Bindings_Generator: could not store a typedef identity.");
        return null;
    }
    capture_source_type_identity(generation, info, clang_getCursorType(cursor));
    if !generation.success return null;
    typedef.type = convert_type(generation, underlying, .TYPEDEF_TARGET);
    if !generation.success return null;
    info.source_type_graph = typedef.type;
    capture_typedef_source(info);
    name_function_parameters(generation, cursor, typedef.type);
    if !generation.success return null;
    return typedef;
}

strip_elaboration :: (type: CXType) -> CXType {
    result := type;
    while true {
        if result.kind == .Elaborated result = clang_Type_getNamedType(result);
        else if result.kind == .Attributed || result.kind == .BTFTagAttributed result = clang_Type_getModifiedType(result);
        else break;
    }
    return result;
}

get_function :: (generation: *Generator_State, cursor: CXCursor, record: *Struct) -> *Function {
    if !generation.success return null;
    state := *generation.parse;
    usr := cursor_usr(generation, cursor);
    if !generation.success return null;
    if find_by_usr(generation, usr) return null;

    function := new_graph_object(generation, Function);
    if !function return null;
    function_info := begin_declaration(
        generation, cast(*Declaration) function, cursor, .FUNCTION, cursor_spelling(generation, cursor),
    );
    if !function_info return null;
    if !map_set(*state.by_usr, usr, cast(*Declaration) function) {
        report_error(generation, "Bindings_Generator: could not store a function identity.");
        return null;
    }
    capture_source_type_identity(generation, function_info, clang_getCursorType(cursor));
    if !generation.success return null;

    mangled := take_foreign_symbol(generation, clang_Cursor_getMangling(cursor));
    if !generation.success return null;
    function.foreign_name = ifx mangled then mangled else function.name;

    if clang_Cursor_isFunctionInlined(cursor) function.decl_flags |= .IS_INLINE;
    storage := clang_Cursor_getStorageClass(cursor);
    if storage == .Static && !record function.decl_flags |= .IS_INLINE;
    if record {
        if clang_CXXMethod_isStatic(cursor)  function.decl_flags |= .IS_STATIC;
        if clang_CXXMethod_isVirtual(cursor) function.decl_flags |= .IS_VIRTUAL;
    }

    function_type := new_graph_object(generation, Function_Type);
    if !function_type return null;
    type := new_graph_object(generation, CType);
    if !type return null;
    type.type_of_function = function_type;
    function.type = type;
    function_info.source_type_graph = function.type;

    if !mark_unsupported_callable_form(generation, type, function_info.source_type) return null;
    function_type.return_type = convert_type(generation, clang_getCursorResultType(cursor), .RETURN);
    if !generation.success return null;
    if clang_Cursor_isVariadic(cursor) function_type.flags |= .VARIADIC;

    count := clang_Cursor_getNumArguments(cursor);
    if count < 0 count = 0;
    for i: 0..count - 1 {
        argument_cursor := clang_Cursor_getArgument(cursor, cast(u32) i);
        argument := new_graph_object(generation, Declaration);
        if !argument return null;
        argument_info := begin_declaration(
            generation, argument, argument_cursor, .DECLARATION, cursor_spelling(generation, argument_cursor),
            with_initializer = generation.parse.cxx_input,
        );
        if !argument_info return null;
        argument.parent = cast(*Declaration) function;
        source_type := clang_getCursorType(argument_cursor);
        argument.type = convert_type(generation, source_type, .PARAMETER);
        if !generation.success return null;
        name_function_parameters(generation, argument_cursor, argument.type);
        if !generation.success return null;
        capture_source_type_facts(generation, argument_info, source_type, argument.type);
        if !generation.success return null;
        if ctype_contains_va_list(generation, argument.type, 0) function_type.flags |= .HAS_VA_LIST;
        if !add_graph_items(generation, *function_type.arguments, argument) return null;
    }
    return function;
}

ctype_contains_va_list :: (generation: *Generator_State, type: *CType, depth: s64) -> bool {
    if !type || depth > 16 return false;
    if type == generation.generator.type_def_va_list return true;
    if type.pointer_to && ctype_contains_va_list(generation, type.pointer_to, depth + 1) return true;
    if type.type_of_typedef && ctype_contains_va_list(generation, type.type_of_typedef.type, depth + 1) return true;
    if type.type_of_function {
        if type.type_of_function.flags & .HAS_VA_LIST return true;
        if ctype_contains_va_list(generation, type.type_of_function.return_type, depth + 1) return true;
        for type.type_of_function.arguments {
            if ctype_contains_va_list(generation, it.type, depth + 1) return true;
        }
    }
    return false;
}

get_global_variable :: (generation: *Generator_State, cursor: CXCursor) -> *Declaration {
    if !generation.success return null;
    state := *generation.parse;
    // A namespace-scope C++ const can have internal linkage even without
    // static. No library can supply that storage to #elsewhere.
    storage := clang_Cursor_getStorageClass(cursor);
    if storage == .Static || clang_getCursorLinkage(cursor) == CXLinkage_Internal {
        parent := clang_getCursorSemanticParent(cursor);
        if parent.kind != .ClassDecl && parent.kind != .StructDecl return null;
    }

    usr := cursor_usr(generation, cursor);
    if !generation.success return null;
    if find_by_usr(generation, usr) return null;

    variable := new_graph_object(generation, Declaration);
    if !variable return null;
    variable_info := begin_declaration(generation, variable, cursor, .DECLARATION, cursor_spelling(generation, cursor));
    if !variable_info return null;
    if !map_set(*state.by_usr, usr, variable) {
        report_error(generation, "Bindings_Generator: could not store a variable identity.");
        return null;
    }
    mangled := take_foreign_symbol(generation, clang_Cursor_getMangling(cursor));
    if !generation.success return null;
    variable.foreign_name = ifx mangled then mangled else variable.name;
    source_type := clang_getCursorType(cursor);
    variable.type = convert_type(generation, source_type, .VARIABLE);
    if !generation.success return null;
    capture_source_type_facts(generation, variable_info, source_type, variable.type);
    if !generation.success return null;
    name_function_parameters(generation, cursor, variable.type);
    if !generation.success return null;
    return variable;
}

Type_Position :: enum {
    FIELD;
    PARAMETER;
    RETURN;
    VARIABLE;
    TYPEDEF_TARGET;
    POINTEE;
}

convert_type :: (generation: *Generator_State, type: CXType, position: Type_Position) -> *CType {
    if !generation.success return null;
    is_const := clang_isConstQualifiedType(type) != 0;
    converted := convert_type_unqualified(generation, type, position);
    if !generation.success || !converted || !is_const || converted.is_const return converted;
    qualified := new_graph_object(generation, CType);
    if !qualified return null;
    qualified.* = converted.*;
    qualified.is_const = true;
    return qualified;
}

convert_type_unqualified :: (generation: *Generator_State, type: CXType, position: Type_Position) -> *CType {
    if !generation.success return null;
    generator := generation.generator;
    if type.kind == {
        case .Void;       return generator.type_def_void;
        case .Bool;       #through;
        case .Char_U;     #through;
        case .UChar;      #through;
        case .Char_S;     #through;
        case .SChar;      #through;
        case .Char16;     #through;
        case .Char32;     #through;
        case .WChar;      #through;
        case .UShort;     #through;
        case .Short;      #through;
        case .UInt;       #through;
        case .Int;        #through;
        case .ULong;      #through;
        case .Long;       #through;
        case .ULongLong;  #through;
        case .LongLong;   return convert_integer_type(generation, type);
        case .Float;      return convert_float_type(generation, type, false);
        case .Double;     return convert_float_type(generation, type, true);
        case .NullPtr;    return pointer_type(generation, generator.type_def_void, type);

        case .Elaborated;       return convert_type(generation, clang_Type_getNamedType(type), position);
        case .Attributed;       return convert_type(generation, clang_Type_getModifiedType(type), position);
        case .BTFTagAttributed; return convert_type(generation, clang_Type_getModifiedType(type), position);
        case .Atomic;
            // An ordinary Jai value cannot preserve C _Atomic access.
            return convert_unsupported_type(generation, type);

        case .Pointer; #through;
        case .LValueReference; #through;
        case .RValueReference;
            pointee := convert_type(generation, clang_getPointeeType(type), .POINTEE);
            if !generation.success return null;
            return pointer_type(generation, pointee, type);
        case .BlockPointer;
            pointee := convert_type(generation, clang_getPointeeType(type), .POINTEE);
            if !generation.success return null;
            result := pointer_type(generation, pointee, type);
            if !result return null;
            if !mark_unsupported_form(generation, result, type) return null;
            return result;

        case .ConstantArray;       return convert_constant_array(generation, type, position);
        case .IncompleteArray;     return convert_unsized_array(generation, type, position);
        case .VariableArray;       return convert_unsized_array(generation, type, position);
        case .DependentSizedArray; return convert_unsized_array(generation, type, position);

        case .Record;          return convert_record_type(generation, type, position);
        case .Enum;            return convert_enum_type(generation, type);
        case .Typedef;         return convert_typedef_type(generation, type, position);
        case .FunctionProto;   return convert_function_type(generation, type);
        case .FunctionNoProto; return convert_function_type(generation, type);

        case .Unexposed;
            canonical := clang_getCanonicalType(type);
            if canonical.kind != .Unexposed return convert_type(generation, canonical, position);
    }
    return convert_unsupported_type(generation, type);
}

convert_integer_type :: (generation: *Generator_State, source: CXType) -> *CType {
    if !generation.success return null;
    integer, valid := c_integer_type_from_cx(generation, source);
    if !generation.success return null;
    if !valid || !integer.rank_known return convert_unsupported_type(generation, source);
    size := clang_Type_getSizeOf(source);
    alignment := clang_Type_getAlignOf(source);
    if size <= 0 || alignment <= 0 || size * 8 != integer.width
        return convert_unsupported_type(generation, source);
    if integer.rank == .BOOL {
        if size == generation.generator.type_def_bool.size
            && alignment == generation.generator.type_def_bool.alignment
        {
            return generation.generator.type_def_bool;
        }
        return convert_unsupported_type(generation, source);
    }
    flags: Number_Flags;
    if integer.width == 8 flags |= ._8BIT;
    else if integer.width == 16 flags |= ._16BIT;
    else if integer.width == 32 flags |= ._32BIT;
    else if integer.width == 64 flags |= ._64BIT;
    else return convert_unsupported_type(generation, source);
    if integer.is_signed flags |= .SIGNED;
    canonical := canonical_number_type(generation.generator, flags);
    if canonical && canonical.size == size && canonical.alignment == alignment return canonical;
    result := new_graph_object(generation, CType);
    if !result return null;
    result.number_flags = flags;
    result.size = size;
    result.alignment = alignment;
    return result;
}

convert_float_type :: (generation: *Generator_State, source: CXType, is_double: bool) -> *CType {
    if !generation.success return null;
    profile := generation.c_float_profile;
    expected_size := ifx is_double then profile.double_size else profile.float_size;
    has_exact_format := ifx is_double then profile.binary64 else profile.binary32;
    size := clang_Type_getSizeOf(source);
    alignment := clang_Type_getAlignOf(source);
    if !has_exact_format || size != expected_size || alignment <= 0
        return convert_unsupported_type(generation, source);
    flags := ifx is_double
        then Number_Flags._64BIT | .SIGNED | .FLOAT
        else Number_Flags._32BIT | .SIGNED | .FLOAT;
    canonical := canonical_number_type(generation.generator, flags);
    if canonical && canonical.size == size && canonical.alignment == alignment return canonical;
    result := new_graph_object(generation, CType);
    if !result return null;
    result.number_flags = flags;
    result.size = size;
    result.alignment = alignment;
    return result;
}

canonical_number_type :: (generator: *Generator, flags: Number_Flags) -> *CType {
    if flags & .FLOAT {
        if flags & ._64BIT return generator.type_def_float64;
        return generator.type_def_float;
    }
    if flags & ._8BIT  return ifx flags & .SIGNED then generator.type_def_s8 else generator.type_def_u8;
    if flags & ._16BIT return ifx flags & .SIGNED then generator.type_def_s16 else generator.type_def_u16;
    if flags & ._32BIT return ifx flags & .SIGNED then generator.type_def_s32 else generator.type_def_u32;
    if flags & ._64BIT return ifx flags & .SIGNED then generator.type_def_s64 else generator.type_def_u64;
    return null;
}

// A procedure type carries no parameter names; the declaration that spells
// it does, as ParmDecl children.
name_function_parameters :: (generation: *Generator_State, cursor: CXCursor, type: *CType) {
    if !generation.success return;
    if !type {
        report_error(generation, "Bindings_Generator: a converted function parameter type is missing.");
        return;
    }
    function_type: *Function_Type;
    if type.type_of_function function_type = type.type_of_function;
    else if type.pointer_to && type.pointer_to.type_of_function function_type = type.pointer_to.type_of_function;
    if !function_type return;
    index := 0;
    for child: children_of(generation, cursor) {
        if !generation.success return;
        if child.kind != .ParmDecl continue;
        if index >= function_type.arguments.count break;
        argument := function_type.arguments[index];
        argument.name = cursor_spelling(generation, child);
        if !generation.success return;
        argument.output_name = argument.name;
        argument.location, _ = location_of(child);
        index += 1;
    }
}

sized :: (type: *CType, from: CXType) -> *CType {
    type.size      = clang_Type_getSizeOf(from);
    type.alignment = clang_Type_getAlignOf(from);
    return type;
}

set_target_pointer_geometry :: (
    generation: *Generator_State,
    type: *CType,
) -> bool {
    if !generation.success || !type return false;
    size, alignment, valid := target_pointer_storage_geometry(generation);
    if !valid {
        report_error(generation, "Bindings_Generator: target pointer storage geometry is invalid.");
        return false;
    }
    type.size = size;
    type.alignment = alignment;
    return true;
}

pointer_type :: (generation: *Generator_State, pointee: *CType, source: CXType = .{}) -> *CType {
    if !generation.success || !pointee return null;
    result := new_graph_object(generation, CType);
    if !result return null;
    if source.kind == .LValueReference || source.kind == .RValueReference {
        if !set_target_pointer_geometry(generation, result) return null;
    } else if source.kind != .Invalid {
        result.size = clang_Type_getSizeOf(source);
        result.alignment = clang_Type_getAlignOf(source);
    } else {
        if !set_target_pointer_geometry(generation, result) return null;
    }
    result.pointer_to = pointee;
    return result;
}

convert_constant_array :: (generation: *Generator_State, type: CXType, position: Type_Position) -> *CType {
    if !generation.success return null;
    array := new_graph_object(generation, CType);
    if !array return null;
    array.array_element_type = convert_type(generation, clang_getArrayElementType(type), .FIELD);
    if !generation.success return null;
    array.array_num_elements = clang_getArraySize(type);
    sized(array, type);
    // Parameter adjustment removes only the outer array extent.
    if position == .PARAMETER return pointer_type(generation, array.array_element_type);
    return array;
}

convert_unsized_array :: (generation: *Generator_State, type: CXType, position: Type_Position) -> *CType {
    if !generation.success return null;
    element := convert_type(generation, clang_getArrayElementType(type), .FIELD);
    if !generation.success return null;
    // Adjust a declared array parameter once to its element pointer.
    if position == .PARAMETER return pointer_type(generation, element);
    array := new_graph_object(generation, CType);
    if !array return null;
    array.array_element_type = element;
    array.array_num_elements = 0;
    array.size = 0;
    array.alignment = element.alignment;
    // Preserve the incomplete-array layer when reached through an
    // explicit pointer, such as `int (*a)[]`.
    return array;
}

convert_record_type :: (
    generation: *Generator_State,
    type: CXType,
    position: Type_Position,
) -> *CType {
    if !generation.success return null;
    declaration := clang_getTypeDeclaration(type);
    record := get_record(generation, declaration);
    if !generation.success return null;
    result := new_graph_object(generation, CType);
    if !result return null;
    result.type_of_struct = record;
    sized(result, type);
    if record && !is_user_cursor(generation, declaration)
        && (position != .POINTEE
            || array_find(
                generation.generator.options.system_types_to_include,
                record.name,
            ))
    {
        // pointer-only system records are optional roots. Required
        // value uses admit them through the selected dependency closure.
        place(generation, cast(*Declaration) record, null);
    }
    if !generation.success return null;
    return result;
}

convert_enum_type :: (generation: *Generator_State, type: CXType) -> *CType {
    if !generation.success return null;
    result := new_graph_object(generation, CType);
    if !result return null;
    result.type_of_enum = get_enum(generation, clang_getTypeDeclaration(type));
    if !generation.success return null;
    return sized(result, type);
}

Typedef_Use :: enum { DECLARED; INCLUDED_SYSTEM; CANONICAL; VA_LIST; }

// A use only borrows the spelling for policy. get_typedef owns the name
// exposed on the graph. Only conversion substitutes the va_list sentinel;
// validation still checks the actual source form.
typedef_use :: (generation: *Generator_State, cursor: CXCursor, recognize_va_list := false) -> Typedef_Use {
    spelling := clang_getCursorSpelling(cursor);
    defer clang_disposeString(spelling);
    name := to_string(clang_getCString(spelling));
    if recognize_va_list && (name == "va_list" || name == "__builtin_va_list" || name == "__gnuc_va_list") return .VA_LIST;
    if is_user_cursor(generation, cursor) return .DECLARED;
    if array_find(generation.generator.options.system_types_to_include, name) return .INCLUDED_SYSTEM;
    return .CANONICAL;
}

convert_typedef_type :: (generation: *Generator_State, type: CXType, position: Type_Position) -> *CType {
    if !generation.success return null;
    declaration := clang_getTypeDeclaration(type);
    use := typedef_use(generation, declaration, recognize_va_list = true);
    if use == .VA_LIST return generation.generator.type_def_va_list;
    if use == .CANONICAL return convert_type(generation, clang_getCanonicalType(type), position);
    typedef := get_typedef(generation, declaration);
    if !generation.success return null;
    if !typedef {
        // The typedef only renames a record or enum; refer to that.
        return convert_type(generation, clang_getTypedefDeclUnderlyingType(declaration), position);
    }
    if use == .INCLUDED_SYSTEM place(generation, cast(*Declaration) typedef, null);
    if !generation.success return null;
    if position == .PARAMETER {
        array_element := typedef_array_parameter_element(generation, clang_getTypedefDeclUnderlyingType(declaration));
        if !generation.success return null;
        if array_element.kind != .Invalid {
            // For Xlib, preserve the incomplete
            // typedef itself, but apply C's array-parameter adjustment at this use.
            // An explicit pointer to the typedef follows .POINTEE and stays an array.
            element := convert_type(generation, array_element, .POINTEE);
            if !generation.success return null;
            return pointer_type(generation, element);
        }
    }
    result := new_graph_object(generation, CType);
    if !result return null;
    result.type_of_typedef = typedef;
    if cx_type_is_reference(type) {
        if !set_target_pointer_geometry(generation, result) return null;
        return result;
    }
    return sized(result, type);
}

mark_unsupported_form :: (generation: *Generator_State, owner: *CType, source: CXType) -> bool {
    if !generation.success || !owner return false;
    if owner.unsupported_spelling return true;
    spelling := take_string(generation, clang_getTypeSpelling(source));
    if !generation.success return false;
    if !spelling {
        report_error(generation, "Bindings_Generator: libclang returned an empty spelling for an unsupported C type.");
        return false;
    }
    owner.unsupported_spelling = spelling;
    report_unsupported(generation, "Unsupported C type \"%\".", spelling);
    return true;
}

mark_unsupported_callable_form :: (generation: *Generator_State, owner: *CType, source: CXType) -> bool {
    if !generation.success || !owner return false;
    callable := source;
    while callable.kind == .Elaborated || callable.kind == .Attributed || callable.kind == .BTFTagAttributed {
        if callable.kind == .Elaborated callable = clang_Type_getNamedType(callable);
        else if callable.kind == .Attributed {
            canonical := clang_getCanonicalType(callable);
            if canonical.kind != .Attributed callable = canonical;
            else {
                if clang_getNumArgTypes(callable) < 0 return mark_unsupported_form(generation, owner, source);
                break;
            }
        } else callable = clang_Type_getModifiedType(callable);
    }
    if callable.kind == .FunctionNoProto return mark_unsupported_form(generation, owner, source);
    if c_call_convention_matches(generation, clang_getFunctionTypeCallingConv(callable)) return true;
    return mark_unsupported_form(generation, owner, source);
}

c_call_convention_matches :: (generation: *Generator_State, convention: CXCallingConv) -> bool {
    if convention == .Default || convention == .C return true;
    options := generation.generator.options;
    if options.os == .LINUX && options.cpu == .X64 && convention == .X86_64SysV return true;
    if options.os == .WINDOWS && options.cpu == .X64 && convention == .X86_64Win64 return true;
    return false;
}

typedef_array_parameter_element :: (generation: *Generator_State, type: CXType) -> CXType {
    if !generation.success return .{};
    if type.kind == .ConstantArray || type.kind == .IncompleteArray
        || type.kind == .VariableArray || type.kind == .DependentSizedArray
    {
        return clang_getArrayElementType(type);
    }
    if type.kind == .Typedef {
        declaration := clang_getTypeDeclaration(type);
        if is_null_cursor(declaration) return .{};
        return typedef_array_parameter_element(
            generation,
            clang_getTypedefDeclUnderlyingType(declaration),
        );
    }
    if type.kind == .Elaborated return typedef_array_parameter_element(generation, clang_Type_getNamedType(type));
    if type.kind == .Attributed || type.kind == .BTFTagAttributed {
        return typedef_array_parameter_element(generation, clang_Type_getModifiedType(type));
    }
    return .{};
}

convert_function_type :: (generation: *Generator_State, type: CXType) -> *CType {
    if !generation.success return null;
    function_type := new_graph_object(generation, Function_Type);
    if !function_type return null;
    function_type.return_type = convert_type(generation, clang_getResultType(type), .RETURN);
    if !generation.success return null;
    if clang_isFunctionTypeVariadic(type) function_type.flags |= .VARIADIC;
    count := clang_getNumArgTypes(type);
    if count < 0 count = 0;
    for i: 0..count - 1 {
        argument := new_graph_object(generation, Declaration);
        if !argument return null;
        argument.kind = .DECLARATION;
        argument_source_type := clang_getArgType(type, cast(u32) i);
        argument.type = convert_type(generation, argument_source_type, .PARAMETER);
        if !generation.success return null;
        argument_info := register_declaration(generation, argument);
        if !argument_info return null;
        capture_source_type_facts(
            generation, argument_info, argument_source_type, argument.type,
        );
        if !generation.success return null;
        if !add_graph_items(generation, *function_type.arguments, argument) return null;
    }
    result := new_graph_object(generation, CType);
    if !result return null;
    result.type_of_function = function_type;
    if !mark_unsupported_callable_form(generation, result, type) return null;
    return result;
}

// Vector, complex, 128-bit and half-precision types have no exact Jai form.
convert_unsupported_type :: (generation: *Generator_State, type: CXType) -> *CType {
    if !generation.success return null;
    result := new_graph_object(generation, CType);
    if !result return null;
    sized(result, type);
    if !mark_unsupported_form(generation, result, type) return null;
    return result;
}

target_triple :: (generation: *Generator_State, os: Operating_System_Tag, cpu: CPU_Tag) -> string {
    if !generation.success return "";
    if os == {
        case .WINDOWS;
            if cpu == .ARM64 return "aarch64-pc-windows-msvc";
            if cpu == .X64 return "x86_64-pc-windows-msvc";
            report_error(generation, "Bindings_Generator: Windows C headers are not mapped for this CPU.");
            return "";
        case .MACOS;
            if cpu == .ARM64 return "arm64-apple-macos";
            if cpu == .X64 return "x86_64-apple-macos";
            report_error(generation, "Bindings_Generator: macOS C headers are not mapped for this CPU.");
            return "";
        case .LINUX;
            if cpu == .ARM64 return "aarch64-unknown-linux-gnu";
            if cpu == .X64 return "x86_64-unknown-linux-gnu";
            report_error(generation, "Bindings_Generator: Linux C headers are not mapped for this CPU.");
            return "";
        case .WASM;
            if cpu != .CUSTOM {
                report_error(generation, "Bindings_Generator: WebAssembly C headers require CPU_Tag.CUSTOM.");
                return "";
            }
            return "wasm64-unknown-unknown";
    }
    report_error(generation, "Bindings_Generator: C header generation is not mapped for OS %.", os);
    return "";
}

explicit_system_headers :: (arguments: [] string) -> bool {
    for arguments {
        if it == "--sysroot" || begins_with(it, "--sysroot=") || begins_with(it, "-isysroot")
            || it == "-nostdinc" || it == "-nostdlibinc" return true;
    }
    return false;
}

// The library is native to this process; headers follow the requested ABI.
// Explicit Clang arguments take priority, including deliberately header-free
// invocations. Never substitute the host C library for a cross target.
add_parser_sysroot :: (generation: *Generator_State, arguments: *[..] string) -> bool {
    options := *generation.generator.options;
    if explicit_system_headers(options.extra_clang_arguments) return true;
    if options.os == .MACOS {
        sdk, ok := parser_environment("SDKROOT");
        if !ok {
            report_error(generation, "Bindings_Generator: could not read SDKROOT: %", parser_environment_error());
            return false;
        }
        #if OS == .MACOS {
            if !sdk sdk = "macosx";
            if !is_absolute_path(sdk) {
                root := parser_xcrun(sdk, "--show-sdk-path");
                if !root {
                    report_error(generation, "Bindings_Generator: xcrun could not locate SDK %. Set SDKROOT to the macOS SDK directory.", sdk);
                    return false;
                }
                sdk = root;
            }
        }
        if sdk {
            if !is_absolute_path(sdk) || !is_directory_path(sdk) {
                report_error(generation, "Bindings_Generator: expected an absolute macOS SDK directory, got %.", sdk);
                return false;
            }
            return add_graph_items(generation, arguments, "-isysroot", copy_operation_string(generation, sdk));
        }
    } else if options.os == .LINUX && options.cpu == .X64 && (OS != .LINUX || CPU != .X64) {
        root, ok := parser_environment("JAI_LINUX_X64_SYSROOT");
        if !ok {
            report_error(generation, "Bindings_Generator: could not read JAI_LINUX_X64_SYSROOT: %", parser_environment_error());
            return false;
        }
        if root {
            if !is_absolute_path(root) || !is_directory_path(root) {
                report_error(generation, "Bindings_Generator: expected an absolute Linux x64 sysroot directory, got %.", root);
                return false;
            }
            return add_graph_items(generation, arguments, format_operation_string(generation, "--sysroot=%", root));
        }
    }
    return true;
}

// Macros.

parse_macro :: (generation: *Generator_State, macro_input: *Effective_Macro) {
    if !generation.success || !macro_input || macro_input.function_like return;
    cursor := macro_input.cursor;
    state := *generation.parse;
    name := macro_input.name;
    existing := find_by_c_name(generation, name);
    if existing && existing.kind == .MACRO_DEFINITION return;
    macro := new_graph_object(generation, Declaration);
    if !macro return;
    begin_declaration(generation, macro, cursor, .MACRO_DEFINITION, name);
    if !generation.success return;
    info := info_of(generation, macro);
    if !generation.success || !info return;
    info.source_tokens = macro_input.replacement_tokens;
    info.has_source_input = true;
    info.source_context = macro_input.source_context;
    info.source_context.semantic_owner = macro;
    macro_input.declaration = macro;
    place(generation, macro, null);
    if !generation.success return;
    if !add_graph_items(generation, *state.macros, macro) return;
    if !map_set(*state.by_c_name, name, macro) {
        report_error(generation, "Bindings_Generator: could not store a macro name.");
        return;
    }
}

// Project a positional C record initializer into the existing visitor graph.
// Expanded tokens carry the same macro policy as scalar C source demands; each
// top-level comma separates initializers, never scalar expression operands.
source_compound_macro :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    info: *Declaration_Info,
    tokens: [] Macro_Token,
    expanded_signature: string,
) -> *Expression, reason: string {
    if info.source_context.cxx return null, "";
    first, count := c_source_tokens_trim_groups(tokens);
    if count < 4 return null, "";
    tokens = .{count = count, data = tokens.data + first};
    if tokens[0].text != "(" return null, "";
    type_end := 1;
    while type_end < tokens.count && tokens[type_end].text != ")" {
        if tokens[type_end].kind != .Identifier && tokens[type_end].kind != .Keyword return null, "";
        type_end += 1;
    }
    if type_end + 1 >= tokens.count || tokens[type_end + 1].text != "{" return null, "";
    if type_end < 2 || tokens[tokens.count - 1].text != "}" return null, "malformed C compound literal";

    name_start := 1;
    tagged := tokens[1].text == "struct";
    if tagged name_start += 1;
    if type_end != name_start + 1 || tokens[name_start].kind != .Identifier
        return null, "compound literal must name an identified C record";
    name := tokens[name_start].text;
    selected := ifx tagged
        then source_type_lookup_tag(generation, *generation.parse.source_types, name, info.source_context.lookup_scope)
        else source_type_lookup(generation, *generation.parse.source_types, name, info.source_context.lookup_scope);
    if selected.status == .ALLOCATION_FAILED report_error(generation, selected.cause);
    if selected.status != .FOUND || !selected.source_owner return null, "compound literal has no unique source type";
    if tagged && selected.source_owner.kind != .StructDecl
        return null, "compound literal tag does not identify a C struct";
    if !tagged && selected.source_owner.kind != .TypedefDecl
        return null, "compound literal name does not identify a C typedef";
    owner := find_by_usr(generation, selected.source_owner.usr);
    if !owner || !owner.type || source_type_witness_for_declaration(generation, owner).kind == .Invalid
        return null, "compound literal lost its source type owner";
    underlying := find_underlying_type(owner.type);
    record := ifx underlying then underlying.type_of_struct else null;
    if !record || record.flags & (.IS_UNION | .IS_CLASS) || record.decl_flags & .IS_FORWARD_DECLARATION
        return null, "compound literal must name a complete non-union C record";
    record_info := info_of(generation, cast(*Declaration) record);
    if !record_info || !record.declarations.count || record.declarations.count != record_info.source_record_member_count
        return null, "compound literal record no longer has its source field sequence";

    return source_compound_fields(generation, bindings, info, tokens, expanded_signature,
        owner, record, type_end + 2, c_macro_output_context(info.source_context));
}

source_compound_fields :: (
    generation: *Generator_State, bindings: *Current_Bindings, info: *Declaration_Info,
    tokens: [] Macro_Token, expanded_signature: string,
    owner: *Declaration, record: *Struct, start: s64, source_context: C_Source_Context,
) -> *Expression, reason: string {
    Parsed_Field :: struct {
        raw: string;
        kind: Literal_Kind;
    }
    raw_fields: [..] Parsed_Field;
    raw_fields.allocator = generation.allocator;
    defer array_free(raw_fields);
    info.source_compound_demands.allocator = generation.allocator;
    constructor := info.source_constructor;
    end := tokens.count - 1;
    if start == end && generation.c_integer_profile.c_epoch != 23
        return null, "empty C compound initializer requires C23";
    previous_index := -1;
    for field: record.declarations {
        if constructor && field && field.kind == .FUNCTION continue;
        field_index := raw_fields.count;
        field_info := info_of(generation, field);
        if !field_info || field.kind != .DECLARATION || field.parent != cast(*Declaration) record
            || !field.name || field.decl_flags & .OMIT_FROM_OUTPUT || field_info.bit_width >= 0
            || field_info.source_index <= previous_index
            || source_type_witness_for_declaration(generation, field).kind == .Invalid
        {
            return null, "compound literal requires its original ordered scalar fields";
        }
        previous_index = field_info.source_index;
        // C aggregates convert directly to the member. For a C++ projection
        // the checked constructor formal owns the conversion; the member
        // initializer must still be a copy of that same float parameter.
        destination := field;
        if constructor {
            parameters := constructor.type.type_of_function.arguments;
            if start >= end || field_index >= parameters.count
                return null, "C++ constructor requires all its arguments";
            destination = parameters[field_index];
            if !destination || destination.parent != cast(*Declaration) constructor
                || source_type_witness_for_declaration(generation, destination).kind != .Float
                || field_info.offset_in_bits != field_index * 32 || field.type != generation.generator.type_def_float
                || destination.type != field.type
                return null, "C++ constructor lost its ordered float parameters or fields";
        }
        value := C_Integer_Result.{
            status = .VALUE,
            value = .{generation.c_integer_profile.signed_int_type, 0},
            is_null_pointer_constant = true,
        };
        if start < end {
            stop := start;
            depth := 0;
            while stop < end {
                text := tokens[stop].text;
                if text == "," && depth == 0 break;
                if text == "{" || text == "}" || text == "[" || text == "]" || text == "."
                    return null, "compound literal designators and nested initializers are not supported";
                if text == "(" depth += 1;
                if text == ")" depth -= 1;
                if depth < 0 return null, "unbalanced compound literal field expression";
                stop += 1;
            }
            if depth || stop == start return null, "malformed compound literal field expression";
            field_tokens: [] Macro_Token = .{count = stop - start, data = tokens.data + start};
            cached := ifx field_index < info.source_compound_demands.count
                then info.source_compound_demands[field_index] else null;
            value = evaluate_expanded_c_tokens(
                generation, field_tokens, source_context, bindings, expanded_signature, cached,
            );
            if field_index == info.source_compound_demands.count
                array_add(*info.source_compound_demands, value.parsed_demand);
            else info.source_compound_demands[field_index] = value.parsed_demand;
            if value.status != .VALUE return null, ifx value.reason then value.reason else "compound literal field expression is unsupported";
            start = ifx stop < end then stop + 1 else end;
        }
        value = c_convert_source_initializer(generation, bindings, destination, .{}, value, source_context);
        if value.status != .VALUE return null, ifx value.reason then value.reason else "compound literal field conversion is unsupported";
        raw := c_source_value_jai_expression(generation, value, null, bindings);
        if !raw return null, "compound literal field has no ordinary Jai representation";
        kind := Literal_Kind.INTEGER;
        if value.is_float kind = .FLOATING_POINT;
        else if value.is_string && !value.is_pointer kind = .STRING;
        else if !value.is_pointer && value.value.type.rank == .BOOL kind = .BOOL;
        array_add(*raw_fields, .{raw, kind});
    }
    if constructor && raw_fields.count != constructor.type.type_of_function.arguments.count
        return null, "C++ constructor no longer initializes every field";
    if start != end return null, "too many compound literal initializers";

    old := info.source_projection_root;
    if old && old.kind == .STRUCT_LITERAL {
        previous := cast(*Struct_Literal) old;
        previous_type := previous.struct_type;
        if previous_type && (previous_type == owner.type || cast(*Declaration) previous_type.type_of_typedef == owner)
            && previous.arguments.count == raw_fields.count
        {
            same := true;
            for raw_fields {
                argument := previous.arguments[it_index];
                item := cast(*Literal) argument;
                if !argument || argument.kind != .LITERAL || item.raw_value != it.raw || item.literal_kind != it.kind {
                    same = false;
                    break;
                }
            }
            if same return old, "";
        }
    }
    literal := new_graph_object(generation, Struct_Literal);
    if !literal return null, "";
    literal.kind = .STRUCT_LITERAL;
    literal.struct_type = owner.type;
    if owner.kind == .TYPEDEF {
        alias := new_graph_object(generation, CType);
        if !alias return null, "";
        alias.type_of_typedef = cast(*Typedef) owner;
        alias.size = owner.type.size;
        alias.alignment = owner.type.alignment;
        literal.struct_type = alias;
    }
    literal.arguments.allocator = generation.allocator;
    for raw_fields {
        field := new_graph_object(generation, Literal);
        if !field || !set_graph_raw_value(generation, field, it.raw) return null, "";
        field.literal_kind = it.kind;
        array_add(*literal.arguments, cast(*Expression) field);
    }
    return cast(*Expression) literal, "";
}

prepare_macro_previews :: (generation: *Generator_State) -> bool {
    if !generation.success return false;
    bindings: Current_Bindings;
    built := current_bindings_build(
        *bindings,
        generation.generator.global_scope.members,
        generation.allocator,
        generation.generator,
    );
    if !built.succeeded {
        report_error(generation, built.cause);
        return false;
    }
    defer current_bindings_dispose(*bindings);
    for macro: generation.parse.macros {
        info := info_of(generation, macro);
        if !info || !info.has_source_input continue;
        if macro_is_enum_projection(generation, macro) {
            if !record_source_projection(generation, info, macro.expression) return false;
            continue;
        }
        tokens: [..] Macro_Token;
        tokens.allocator = generation.allocator;
        defer array_free(tokens);
        source, expanded := expand_c_object_macro(generation, macro, *tokens, *bindings, compound_type_forwarding = true);
        if expanded.status == .VALUE {
            expression, alias_status, alias_reason := source_macro_alias_projection(
                generation,
                *bindings,
                macro,
                info,
                tokens,
            );
            if !generation.success return false;
            if alias_status == .FOUND {
                macro.expression = expression;
                if !record_source_projection(generation, info, expression) return false;
                continue;
            }
            if alias_status != .ABSENT {
                report_unsupported(generation, "Skipping macro %: %.", macro.name, alias_reason);
                continue;
            }
            compound, reason := source_compound_macro(generation, *bindings, info, tokens, expanded.source_signature);
            if !generation.success return false;
            if compound {
                macro.expression = compound;
                if !record_source_projection(generation, info, compound) return false;
                continue;
            }
            if reason {
                report_unsupported(generation, "Skipping macro %: %.", macro.name, reason);
                continue;
            }
        }
        value := evaluate_expanded_c_object_macro(generation, macro, source, tokens, expanded, *bindings);
        if !generation.success return false;
        if value.status == .NO_VALUE continue;
        if value.status != .VALUE {
            if value.status == .INVALID || value.status == .UNSUPPORTED || value.status == .CYCLE {
                report_unsupported(generation, "Skipping macro %: %.", macro.name, value.reason);
                continue;
            }
            report_unsupported(generation, "Skipping macro %: it has no printable source value.", macro.name);
            continue;
        }
        literal_kind := Literal_Kind.INTEGER;
        raw: string;
        if value.is_float {
            literal_kind = .FLOATING_POINT;
            raw = c_float_jai_expression(generation, value.float_width, value.float_bits, value.float_type_owner, *bindings);
        } else if value.is_string {
            literal_kind = .STRING;
            raw = c_jai_string_literal_expression(generation, value.string_value);
        } else if value.is_pointer {
            raw = c_pointer_jai_expression(generation, value, *bindings);
        } else {
            if value.value.type.rank == .BOOL literal_kind = .BOOL;
            if value.parsed_demand && value.parsed_demand.root_is_character {
                literal_kind = .CHARACTER;
                raw = c_typed_character_jai_expression(generation, value.value);
            } else {
                raw = c_integer_jai_expression(generation, value.value, *bindings);
            }
        }
        if !generation.success return false;
        if !raw {
            report_error(generation, "Bindings_Generator: C scalar macro % has no printable Jai preview.", macro.name);
            return false;
        }
        literal := new_graph_object(generation, Literal);
        if !literal return false;
        literal.literal_kind = literal_kind;
        if !set_graph_raw_value(generation, literal, raw) return false;
        macro.expression = cast(*Expression) literal;
        if !record_source_preview(generation, info, literal) return false;
    }
    return true;
}

source_macro_alias_projection :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    macro: *Declaration,
    info: *Declaration_Info,
    expanded: [] Macro_Token,
) -> expression: *Expression, status: Type_Lookup_Status, reason: string {
    tokens := c_source_token_range_view(generation, info.source_tokens);
    node_name, parentheses, is_identifier := c_source_tokens_identifier(tokens);
    if !is_identifier return null, .ABSENT, "";
    selected: *Declaration;
    // Preprocessing precedes ordinary lookup, including inside qualified
    // names. Preserve a public macro edge only when expanding the target
    // on its own would not enable a name suppressed by this root.
    for tokens {
        if it.kind != .Identifier || it.macro_disabled || it.text == macro.name continue;
        effective := c_effective_macro(generation, it.text);
        if !effective || effective.function_like continue;
        if it.text != node_name || !effective.declaration return null, .ABSENT, "";
        for token: expanded {
            if token.macro_disabled && token.text == macro.name return null, .ABSENT, "";
        }
        selected = effective.declaration;
    }
    if !selected {
        enum_value, enum_status := source_enum_value_lookup(
            generation,
            *generation.parse.source_types,
            node_name,
            info.source_context.lookup_scope,
        );
        if enum_status == .ALLOCATION_FAILED {
            report_error(generation, "Bindings_Generator: source enumerator lookup allocation failed.");
            return null, .ALLOCATION_FAILED, "source enumerator lookup allocation failed";
        }
        if enum_status == .AMBIGUOUS return null, .MALFORMED, "identifier has multiple source enumerator owners";
        if enum_status == .FOUND && enum_value {
            selected = find_by_usr(generation, enum_value.usr);
        }
    }
    if !selected {
        source := source_type_lookup(
            generation,
            *generation.parse.source_types,
            node_name,
            info.source_context.lookup_scope,
        );
        if source.status == .ALLOCATION_FAILED {
            report_error(generation, source.cause);
            return null, source.status, source.cause;
        }
        if source.status == .AMBIGUOUS return null, .MALFORMED, "identifier has multiple source type owners";
        if source.status == .FOUND && source.source_owner
            selected = find_by_usr(generation, source.source_owner.usr);
    }
    if !selected {
        // A root C macro alias can name an emitted type or enumerator from a
        // namespace even when its replacement tokens have no lexical scope.
        current := c_current_binding_identifier(
            generation, bindings, node_name, info.source_context,
        );
        if !generation.success
            return null, .ALLOCATION_FAILED, "could not resolve the current C macro alias owner";
        if current.classification == .ENUM_CONSTANT
            || current.classification == .TYPE_NAME
        {
            selected = current.lookup.declaration;
        } else if current.classification == .OMITTED {
            return null, .BLOCKED, "source alias has no current emitted declaration owner";
        } else if current.classification == .AMBIGUOUS {
            return null, .AMBIGUOUS, "identifier has multiple current C declaration owners";
        }
    }
    if !generation.success return null, .ALLOCATION_FAILED, "could not map source alias to its current declaration";
    if !selected return null, .ABSENT, "";
    membership := current_bindings_lookup_owner(bindings, selected);
    if membership.status == .ALLOCATION_FAILED return null, membership.status, membership.cause;
    if membership.status != .FOUND return null, membership.status, "source alias has no current emitted declaration owner";

    identifier := new_graph_object(generation, Identifier);
    if !identifier return null, .ALLOCATION_FAILED, "could not allocate a public source alias projection";
    identifier.kind = .IDENTIFIER;
    identifier.name = copy_graph_string(generation, node_name);
    if !generation.success return null, .ALLOCATION_FAILED, "could not retain public source alias spelling";
    identifier.declaration = selected;
    result := cast(*Expression) identifier;
    while parentheses > 0 {
        group := new_graph_object(generation, Parentheses);
        if !group return null, .ALLOCATION_FAILED, "could not allocate a public grouping projection";
        group.kind = .PARENTHESES;
        group.inner = result;
        result = cast(*Expression) group;
        parentheses -= 1;
    }
    return result, .FOUND, "";
}

collect_macro_definitions :: (generation: *Generator_State, children: [] CXCursor) -> bool {
    // Like collect_user_macro_roots, this consumes preprocessing records:
    // even definitions written within a namespace are TU children.
    for child: children {
        if child.kind != .MacroDefinition continue;
        name := take_operation_string(generation, clang_getCursorSpelling(child));
        if !generation.success return false;
        if !name || begins_with(name, "__jai_bindings_") continue;
        row: Macro_Definition_Input;
        row.name = name;
        row.cursor = child;
        row.function_like = clang_Cursor_isMacroFunctionLike(child) != 0;
        row.user_definition = is_user_cursor(generation, child);
        if !generation.success return false;
        array_add(*generation.parse.macro_definitions, row);
    }

    // Rows stop moving before the lookup stores pointers into the array.
    for * generation.parse.macro_definitions {
        row := it;
        existing := cast(*Macro_Definition_Input) map_find(*generation.parse.macro_definition_by_name, row.name);
        if existing {
            row.next_name = existing;
            if !map_set(*generation.parse.macro_definition_by_name, row.name, row) {
                report_error(generation, "Bindings_Generator: could not link macro redefinitions.");
                return false;
            }
        } else if !map_set(*generation.parse.macro_definition_by_name, row.name, row) {
            report_error(generation, "Bindings_Generator: could not index macro definitions.");
            return false;
        }
    }
    return generation.success;
}

macro_replacement_tokens :: (generation: *Generator_State, cursor: CXCursor, tokens: *[..] Macro_Token) -> bool {
    if !generation.success return false;
    native_tokens: *CXToken;
    count: u32;
    clang_tokenize(generation.parse.unit, clang_getCursorExtent(cursor), *native_tokens, *count);
    defer clang_disposeTokens(generation.parse.unit, native_tokens, count);
    if count <= 1 return true;
    for i: 1..cast(s64) count - 1 {
        token := native_tokens[i];
        kind := clang_getTokenKind(token);
        if kind == .Comment continue;
        text := take_operation_string(generation, clang_getTokenSpelling(generation.parse.unit, token));
        if !generation.success return false;
        array_add(tokens, .{kind = kind, text = text});
    }
    return true;
}

add_macro_dependency_names :: (
    generation: *Generator_State,
    definition: *Macro_Definition_Input,
    needed: *Name_Map,
    pending: *[..] string,
) -> bool {
    if !generation.success return false;
    tokens: [..] Macro_Token;
    tokens.allocator = generation.allocator;
    defer array_free(tokens);
    if !macro_replacement_tokens(generation, definition.cursor, *tokens) return false;
    // A function recipe starts with its formal list. Only free names in
    // the replacement can introduce dependencies; actual arguments belong
    // to the caller. Walk nested definitions via the same pending queue.
    body := 0;
    if definition.function_like {
        while body < tokens.count && tokens[body].text != ")" body += 1;
        if body == tokens.count return true; // No usable recipe.
        body += 1;
    }
    for tokens {
        if it_index < body continue;
        // libclang still spells a redefined keyword as a keyword. Retain
        // its active-definition witness so expansion can decline that spelling.
        if it.kind != .Identifier && !(it.kind == .Keyword
            && map_contains(*generation.parse.macro_definition_by_name, it.text)) continue;
        if map_contains(needed, it.text) continue;
        if definition.function_like {
            // Avoid probing ordinary C names and variadic placeholders.
            name := it.text;
            if !map_contains(*generation.parse.macro_definition_by_name, name) continue;
            formal := false;
            for i: 1..body - 2 if tokens[i].text == name { formal = true; break; }
            if formal continue;
        }
        if !map_set(needed, it.text, null) {
            report_error(generation, "Bindings_Generator: could not grow effective-macro closure.");
            return false;
        }
        array_add(pending, it.text);
    }
    return generation.success;
}

build_macro_query_closure :: (generation: *Generator_State, roots: [] string, user_root_count: s64, queries: *[..] Macro_Query) -> bool {
    needed: Name_Map;
    needed.allocator = generation.allocator;
    defer dispose_name_map(*needed);
    pending: [..] string;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    for roots {
        // Unlike user definitions, pragma operand identifiers are candidates:
        // only actual macro definitions should produce a synthetic query.
        if it_index >= user_root_count && !map_contains(*generation.parse.macro_definition_by_name, it) continue;
        if map_contains(*needed, it) continue;
        if !map_set(*needed, it, null) {
            report_error(generation, "Bindings_Generator: could not seed effective-macro closure.");
            return false;
        }
        array_add(*pending, it);
    }
    index := 0;
    while index < pending.count {
        name := pending[index];
        index += 1;
        definition := cast(*Macro_Definition_Input) map_find(*generation.parse.macro_definition_by_name, name);
        while definition {
            if !add_macro_dependency_names(generation, definition, *needed, *pending) return false;
            definition = definition.next_name;
        }
    }
    for pending {
        query: Macro_Query;
        query.name = it;
        definition := cast(*Macro_Definition_Input) map_find(*generation.parse.macro_definition_by_name, it);
        // A final `defined` witness plus a unique captured definition proves
        // the recipe even when libclang supplies no function expansion cursor.
        if definition && definition.function_like && !definition.next_name {
            recipe: [..] Macro_Token;
            recipe.allocator = generation.allocator;
            defer array_free(recipe);
            if !macro_replacement_tokens(generation, definition.cursor, *recipe) return false;
            query.unique_function_recipe = append_c_source_tokens(generation, recipe);
        }
        while definition {
            if definition.function_like {
                query.had_function_like_definition = true;
                if definition.user_definition query.user_function_like_definition = true;
            }
            definition = definition.next_name;
        }
        array_add(queries, query);
    }
    return generation.success;
}

append_macro_queries :: (generation: *Generator_State, source: string, queries: *[..] Macro_Query) -> string {
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    append(*builder, source);
    line: u32 = 1;
    if source.count && source[source.count - 1] != #char "\n" { append(*builder, "\n"); line += 1; }
    for source if it == #char "\n" line += 1;
    generation.parse.synthetic_helper_first_line = line;
    for * queries.* {
        query := it;
        query.probe_name = format_operation_string(generation, "__jai_bindings_macro_probe_%", it_index);
        if !generation.success return "";
        print_to_builder(*builder,
            "#if defined(%)\nstatic const int __jai_bindings_macro_probe_% = 1;\n#endif\n",
            query.name, it_index);
    }
    return operation_builder_string(generation, *builder);
}

is_c_float_token :: (token: string) -> bool {
    if !token || token[0] == #char "'" || c_is_c_string_literal_token(token) return false;
    end := token.count;
    last := to_lower(token[end - 1]);
    if last == #char "f" || last == #char "l" end -= 1;
    if end <= 0 return false;
    position: s64;
    is_hex := end >= 2 && token[0] == #char "0"
        && (token[1] == #char "x" || token[1] == #char "X");
    if is_hex position = 2;
    radix: u64 = ifx is_hex then 16 else 10;
    before := c_scan_c_float_digits(token, *position, end, radix, allow_separators = true);
    has_dot := false;
    after: s64;
    if position < end && token[position] == #char "." {
        has_dot = true;
        position += 1;
        after = c_scan_c_float_digits(token, *position, end, radix, allow_separators = true);
    }
    if before + after == 0 return false;
    if is_hex {
        if position >= end || (token[position] != #char "p" && token[position] != #char "P")
            return false;
    } else if position < end && (token[position] == #char "e" || token[position] == #char "E") {
    } else if has_dot {
        return position == end;
    } else {
        return false;
    }
    position += 1;
    if position < end && (token[position] == #char "+" || token[position] == #char "-")
        position += 1;
    exponent_digits := c_scan_c_float_digits(token, *position, end, 10, allow_separators = true);
    return exponent_digits > 0 && position == end;
}

c_scan_c_float_digits :: (
    token: string,
    position: *s64,
    end: s64,
    radix: u64,
    allow_separators: bool,
) -> s64 {
    count: s64;
    previous_was_digit := false;
    while position.* < end {
        digit, valid_digit := c_digit_value(token[position.*], radix);
        if valid_digit {
            count += 1;
            previous_was_digit = true;
            position.* += 1;
            continue;
        }
        if token[position.*] == #char "'" && allow_separators
            && previous_was_digit && position.* + 1 < end
        {
            _, next_is_digit := c_digit_value(token[position.* + 1], radix);
            if next_is_digit {
                previous_was_digit = false;
                position.* += 1;
                continue;
            }
        }
        break;
    }
    return count;
}

collect_float_lexical_tokens :: (generation: *Generator_State, seen: *Name_Map, tokens: [] Macro_Token) -> bool {
    separators_supported := ifx generation.c_integer_profile.is_cxx
        then generation.c_integer_profile.cxx_epoch >= 14
        else generation.c_integer_profile.c_epoch == 23;
    for * tokens {
        if it.kind != .Literal || !is_c_float_token(it.text) || map_contains(seen, it.text) continue;
        if contains(it.text, "'") && !separators_supported {
            report_unsupported(generation, "Skipping C floating token %: digit separators are not valid in the selected language epoch.", it.text);
            continue;
        }
        width: u8 = 64;
        last := to_lower(it.text[it.text.count - 1]);
        if last == #char "f" width = 32;
        else if last == #char "l" {
            report_unsupported(generation, "Skipping C floating token %: long double has no exact Jai representation.", it.text);
            continue;
        }
        row: Float_Lexical_Query;
        row.token = copy_operation_string(generation, it.text);
        row.name = format_operation_string(generation, "__jai_bindings_float_probe_%", generation.parse.float_lexical_queries.count);
        row.width = width;
        if !generation.success return false;
        if !map_set(seen, row.token, cast(*void) 1) {
            report_error(generation, "Bindings_Generator: could not retain floating-token lexical queries.");
            return false;
        }
        array_add(*generation.parse.float_lexical_queries, row);
    }
    return generation.success;
}

append_float_lexical_queries :: (generation: *Generator_State) -> string {
    queries := *generation.parse.float_lexical_queries;
    queries.count = 0;
    seen: Name_Map;
    seen.allocator = generation.allocator;
    defer dispose_name_map(*seen);
    // Before projections and visitors the captured replacements are authoritative.
    // Only identifiers can introduce or suppress tokens. Keep expansion order and
    // reject a whole failed root before submitting any of its literals.
    expanded: [..] Macro_Token;
    expanded.allocator = generation.allocator;
    defer array_free(expanded);
    for * generation.parse.effective_macros {
        macro := it;
        if macro.function_like continue;
        tokens := c_source_token_range_view(generation, macro.replacement_tokens);
        if !generation.success return "";
        if c_has_expandable_identifier(tokens) {
            expanded.count = 0;
            result := expand_c_token_sequence(generation, tokens, macro.name, *expanded);
            if result.status != .VALUE continue;
            tokens = expanded;
        }
        if !collect_float_lexical_tokens(generation, *seen, tokens) return "";
    }
    // C++ parameter and field defaults need the same target-format decoding
    // as macro values, even when no object-like macro spells their literal.
    for generation.info.keys {
        if !it continue;
        info := cast(*Declaration_Info) generation.info.values[it_index];
        if !info.has_source_input || is_null_cursor(info.source_initializer_cursor) continue;
        tokens := c_source_token_range_view(generation, info.source_tokens);
        if c_has_expandable_identifier(tokens) {
            expanded.count = 0;
            result := expand_c_token_sequence(generation, tokens, "", *expanded);
            if result.status != .VALUE continue;
            tokens = expanded;
        }
        if !collect_float_lexical_tokens(generation, *seen, tokens) return "";
    }
    if !generation.success return "";
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    for * queries.* {
        row := it;
        row.line = cast(u32) it_index + 1;
        prefix := "static const __typeof__(";
        middle := format_operation_string(generation, ") % = ", row.name);
        if !generation.success return "";
        row.type_column = cast(u32) prefix.count + 1;
        row.value_column = row.type_column + cast(u32) row.token.count + cast(u32) middle.count;
        append(*builder, prefix);
        append(*builder, row.token);
        append(*builder, middle);
        append(*builder, row.token);
        append(*builder, ";\n");
        if builder.failed {
            report_error(generation, "Bindings_Generator: could not render floating-token lexical queries.");
            return "";
        }
    }
    return operation_builder_string(generation, *builder);
}

prepare_float_lexical_queries :: (
    generation: *Generator_State,
    arguments: [] string,
) -> bool {
    source := append_float_lexical_queries(generation);
    if !generation.success return false;
    if !generation.parse.float_lexical_queries.count return true;
    profile_arguments, arguments_ok := c_build_profile_arguments(generation, arguments);
    defer array_free(profile_arguments.values);
    if !arguments_ok return false;
    c_arguments: [..] *u8;
    c_arguments.allocator = generation.allocator;
    defer array_free(c_arguments);
    for profile_arguments.values
        array_add(*c_arguments, operation_c_string(generation, it));
    if !generation.success return false;
    filename := format_operation_string(generation, "%.__float_lexical_queries", generation.parse.main_file_name);
    contents := operation_c_string(generation, source);
    name := operation_c_string(generation, filename);
    if !generation.success return false;
    unsaved: CXUnsavedFile;
    unsaved.Filename = name;
    unsaved.Contents = contents;
    if !set_unsaved_length(generation, *unsaved, source.count) return false;
    options := CX_Translation_Unit_Options.DETAILED_PREPROCESSING_RECORD | .SKIP_FUNCTION_BODIES;
    generation.parse.float_unit = clang_parseTranslationUnit(
        generation.index,
        name,
        c_arguments.data,
        cast(s32) c_arguments.count,
        *unsaved,
        1,
        cast(u32) options,
    );
    if !generation.parse.float_unit {
        report_error(generation, "Bindings_Generator: libclang could not parse floating-token lexical queries.");
        return false;
    }
    if !read_float_query_diagnostics(generation, name) return false;
    if !visit_parsed_sources(generation, generation.parse.float_unit, unsaved.Filename) return false;
    return read_float_lexical_queries(generation, clang_getTranslationUnitCursor(generation.parse.float_unit));
}

float_query_column_matches :: (query: *Float_Lexical_Query, column: u32) -> bool {
    type_end := query.type_column + cast(u32) query.token.count;
    value_end := query.value_column + cast(u32) query.token.count;
    return (column >= query.type_column && column <= type_end)
        || (column >= query.value_column && column <= value_end);
}

float_query_range_matches :: (
    unit: CXTranslationUnit,
    expected_file: CXFile,
    query: *Float_Lexical_Query,
    range: CXSourceRange,
) -> bool {
    start_file: CXFile;
    start_line: u32;
    start_column: u32;
    start_offset: u32;
    end_file: CXFile;
    end_line: u32;
    end_column: u32;
    end_offset: u32;
    clang_getExpansionLocation(clang_getRangeStart(range), *start_file, *start_line, *start_column, *start_offset);
    clang_getExpansionLocation(clang_getRangeEnd(range), *end_file, *end_line, *end_column, *end_offset);
    if start_file != expected_file || end_file != expected_file
        || start_line > query.line || end_line < query.line
    {
        return false;
    }
    if start_line < query.line || end_line > query.line return true;
    type_end := query.type_column + cast(u32) query.token.count;
    value_end := query.value_column + cast(u32) query.token.count;
    overlaps := (start_column <= type_end && end_column >= query.type_column)
        || (start_column <= value_end && end_column >= query.value_column);
    return overlaps;
}

read_float_query_diagnostics :: (generation: *Generator_State, filename: *u8) -> bool {
    unit := generation.parse.float_unit;
    expected_file := clang_getFile(unit, filename);
    if !expected_file {
        report_error(generation, "Bindings_Generator: floating-token diagnostic file identity is unavailable.");
        return false;
    }
    for index: 0..cast(s64) clang_getNumDiagnostics(unit) - 1 {
        diagnostic := clang_getDiagnostic(unit, cast(u32) index);
        severity := clang_getDiagnosticSeverity(diagnostic);
        if severity == .Error || severity == .Fatal {
            file: CXFile;
            line: u32;
            column: u32;
            offset: u32;
            clang_getExpansionLocation(clang_getDiagnosticLocation(diagnostic), *file, *line, *column, *offset);
            text := take_operation_string(generation, clang_formatDiagnostic(diagnostic, clang_defaultDiagnosticDisplayOptions()));
            if !generation.success {
                clang_disposeDiagnostic(diagnostic);
                return false;
            }
            matched_index: s64 = -1;
            range_count := clang_getDiagnosticNumRanges(diagnostic);
            for query_index: 0..generation.parse.float_lexical_queries.count - 1 {
                query := *generation.parse.float_lexical_queries[query_index];
                match := false;
                if range_count {
                    for range_index: 0..cast(s64) range_count - 1 {
                        if float_query_range_matches(
                            unit,
                            expected_file,
                            query,
                            clang_getDiagnosticRange(diagnostic, cast(u32) range_index),
                        ) {
                            match = true;
                            break;
                        }
                    }
                } else {
                    match = file == expected_file && line == query.line
                        && float_query_column_matches(query, column);
                }
                if !match continue;
                if matched_index >= 0 {
                    clang_disposeDiagnostic(diagnostic);
                    report_error(generation, "Bindings_Generator: one floating-token diagnostic spans multiple lexical queries: %.", text);
                    return false;
                }
                matched_index = query_index;
            }
            if matched_index >= 0 {
                query := *generation.parse.float_lexical_queries[matched_index];
                query.status = .INVALID;
                query.reason = format_operation_string(
                    generation,
                    "libclang rejected floating token %: %:%: %",
                    query.token,
                    line,
                    column,
                    text,
                );
            } else {
                clang_disposeDiagnostic(diagnostic);
                report_error(generation, "Bindings_Generator: floating-token query diagnostics did not identify a token in its synthetic file: %.", text);
                return false;
            }
        } else if severity == .Warning && generation.generator.options.log_unsupported {
            text := take_operation_string(generation, clang_formatDiagnostic(diagnostic, clang_defaultDiagnosticDisplayOptions()));
            if !generation.success {
                clang_disposeDiagnostic(diagnostic);
                return false;
            }
            log("%", text);
        }
        clang_disposeDiagnostic(diagnostic);
    }
    return generation.success;
}

read_float_lexical_queries :: (generation: *Generator_State, root: CXCursor) -> bool {
    for cursor: children_of(generation, root) {
        if clang_getCursorKind(cursor) != .VarDecl continue;
        name := cursor_spelling(generation, cursor);
        if !generation.success return false;
        for * generation.parse.float_lexical_queries {
            query := it;
            if query.ready || query.status != .VALUE || query.name != name continue;
            if (query.width == 32 && !generation.c_float_profile.binary32)
                || (query.width == 64 && !generation.c_float_profile.binary64)
            {
                query.status = .UNSUPPORTED;
                query.reason = format_operation_string(generation, "target floating token % uses a non-IEEE format without an admitted Jai literal", query.token);
                continue;
            }
            type := clang_getCanonicalType(clang_getCursorType(cursor));
            expected_kind: CXTypeKind = ifx query.width == 32 then .Float else .Double;
            if type.kind != expected_kind || clang_Type_getSizeOf(type) != query.width / 8 {
                query.status = .UNSUPPORTED;
                query.reason = format_operation_string(generation, "floating token % has an unexpected target literal type", query.token);
                continue;
            }
            result := clang_Cursor_Evaluate(cursor);
            if !result {
                query.status = .UNSUPPORTED;
                query.reason = format_operation_string(generation, "libclang could not decode floating token %", query.token);
                continue;
            }
            kind := clang_EvalResult_getKind(result);
            if kind != CXEval_Float {
                clang_EvalResult_dispose(result);
                query.status = .UNSUPPORTED;
                query.reason = format_operation_string(generation, "libclang returned no floating value for token %", query.token);
                continue;
            }
            extracted: C_Float64_Representation;
            extracted.value = clang_EvalResult_getAsDouble(result);
            clang_EvalResult_dispose(result);
            if query.width == 32 {
                narrowed := c_float_convert_format(64, extracted.bits, 32);
                query.bits = narrowed.bits;
            } else {
                query.bits = extracted.bits;
            }
            query.ready = true;
            query.status = .VALUE;
            break;
        }
    }
    if !generation.success return false;
    for * generation.parse.float_lexical_queries {
        query := it;
        if !query.ready && query.status == .VALUE {
            query.status = .UNSUPPORTED;
            query.reason = format_operation_string(generation, "libclang produced no lexical result for floating token %", query.token);
        }
    }
    for * generation.parse.float_lexical_queries {
        query := it;
        if !map_set(*generation.parse.float_query_by_token, query.token, query) {
            report_error(generation, "Bindings_Generator: could not index decoded floating tokens.");
            return false;
        }
    }
    return true;
}

is_synthetic_helper_cursor :: (generation: *Generator_State, cursor: CXCursor) -> bool {
    if !generation.parse.synthetic_helper_first_line return false;
    file: CXFile;
    line: u32;
    column: u32;
    offset: u32;
    clang_getExpansionLocation(clang_getCursorLocation(cursor), *file, *line, *column, *offset);
    if !file || line < generation.parse.synthetic_helper_first_line return false;
    if generation.parse.synthetic_file && file == generation.parse.synthetic_file return true;
    native_name := clang_getFileName(file);
    name := to_string(clang_getCString(native_name));
    clang_disposeString(native_name);
    return name == generation.parse.main_file_name;
}

collect_effective_macro_references :: (
    generation: *Generator_State,
    children: [] CXCursor,
    queries: *[..] Macro_Query,
) -> bool {
    pending: [..] [] CXCursor;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    array_add(*pending, children);
    while pending.count {
        scope := pending[pending.count - 1];
        pending.count -= 1;
        for child: scope {
            kind := child.kind;
            if kind == .LinkageSpec || kind == .Namespace {
                array_add(*pending, children_of(generation, child));
                continue;
            }
            if kind != .VarDecl && kind != .MacroExpansion continue;
            file: CXFile;
            line: u32;
            clang_getExpansionLocation(clang_getCursorLocation(child), *file, *line, null, null);
            if !file || line < generation.parse.synthetic_helper_first_line continue;
            // append_macro_queries emits three lines per query: #if, probe, #endif.
            relative := line - generation.parse.synthetic_helper_first_line;
            ordinal := relative / 3;
            if ordinal >= queries.count continue;
            if relative % 3 != (ifx kind == .VarDecl then 1 else 0) continue;
            if file != generation.parse.synthetic_file {
                native_name := clang_getFileName(file);
                same_file := to_string(clang_getCString(native_name)) == generation.parse.main_file_name;
                clang_disposeString(native_name);
                if !same_file continue;
            }
            query := *queries.data[ordinal];
            name := take_operation_string(generation, clang_getCursorSpelling(child));
            if !generation.success return false;
            if kind == .VarDecl {
                if query.probe_name == name query.defined = true;
            } else if query.name == name && !query.found_definition {
                definition := clang_getCursorReferenced(child);
                if is_null_cursor(definition) || clang_getCursorKind(definition) != .MacroDefinition {
                    // Intrinsics such as __has_attribute are defined in the
                    // preprocessor but have no source replacement list.
                    if clang_Cursor_isMacroBuiltin(child) != 0 {
                        query.compiler_builtin = true;
                        continue;
                    }
                    report_error(generation, "Bindings_Generator: libclang did not resolve the active definition of macro %.", name);
                    return false;
                }
                row: Effective_Macro;
                row.name = query.name;
                row.cursor = definition;
                row.function_like = clang_Cursor_isMacroFunctionLike(definition) != 0;
                row.user_definition = is_user_cursor(generation, definition);
                if !generation.success return false;
                array_add(*generation.parse.effective_macros, row);
                query.found_definition = true;
            }
        }
        if !generation.success return false;
    }
    for query: queries.* {
        if !query.defined || query.compiler_builtin || query.found_definition continue;
        if query.had_function_like_definition {
            row: Effective_Macro;
            row.name = query.name;
            row.function_like = true;
            row.user_definition = query.user_function_like_definition;
            row.replacement_tokens = query.unique_function_recipe;
            array_add(*generation.parse.effective_macros, row);
        } else {
            report_error(generation, "Bindings_Generator: libclang did not expose the active object-like definition of %.", query.name);
            return false;
        }
    }
    for * generation.parse.effective_macros {
        if !map_set(*generation.parse.effective_macro_by_name, it.name, it) {
            report_error(generation, "Bindings_Generator: could not index effective macro definitions.");
            return false;
        }
    }
    return capture_effective_macro_tokens(generation);
}

capture_effective_macro_tokens :: (generation: *Generator_State) -> bool {
    if !generation.success return false;
    state := *generation.parse;
    for * state.effective_macros {
        macro := it;
        if is_null_cursor(macro.cursor) continue;
        macro.source_context = source_context_for_cursor(generation, macro.cursor, macro_definition = true);
        if !generation.success return false;
        replacement: [..] Macro_Token;
        replacement.allocator = generation.allocator;
        if !macro_replacement_tokens(generation, macro.cursor, *replacement) {
            array_free(replacement);
            return false;
        }
        macro.replacement_tokens = append_c_source_tokens(generation, replacement);
        if !generation.success {
            array_free(replacement);
            return false;
        }
        array_free(replacement);
    }
    return generation.success;
}

c_graph_type_for_integer :: (
    generation: *Generator_State,
    integer: C_Integer_Type,
) -> *CType {
    if integer.rank == .BOOL return generation.generator.type_def_bool;
    return canonical_number_type(generation.generator, c_integer_number_flags(integer));
}

c_integer_number_flags :: (integer: C_Integer_Type) -> Number_Flags {
    flags: Number_Flags;
    if integer.width == 8 flags |= ._8BIT;
    else if integer.width == 16 flags |= ._16BIT;
    else if integer.width == 32 flags |= ._32BIT;
    else if integer.width == 64 flags |= ._64BIT;
    else return 0;
    if integer.is_signed flags |= .SIGNED;
    return flags;
}

c_keyword_type :: (
    generation: *Generator_State,
    name: string,
) -> Type_Lookup_Result {
    if name == "void" {
        result: Type_Lookup_Result;
        result.status = .FOUND;
        result.type = generation.generator.type_def_void;
        result.rendered_name = "void";
        return result;
    }
    if name == "float" {
        result: Type_Lookup_Result;
        result.status = .FOUND;
        if generation.c_float_profile.binary32 {
            result.type = generation.generator.type_def_float;
            result.rendered_name = "float32";
        } else {
            result.cause = "C float has no exact Jai float32 representation";
        }
        return result;
    }
    if name == "double" {
        result: Type_Lookup_Result;
        result.status = .FOUND;
        if generation.c_float_profile.binary64 {
            result.type = generation.generator.type_def_float64;
            result.rendered_name = "float64";
        } else {
            result.cause = "C double has no exact Jai float64 representation";
        }
        return result;
    }
    if name == "_Bool" {
        result: Type_Lookup_Result;
        result.status = .FOUND;
        result.type = generation.generator.type_def_bool;
        result.rendered_name = "bool";
        return result;
    }
    if name == "bool" && (generation.parse.cxx_input
        || generation.c_integer_profile.c_epoch == 23)
    {
        result: Type_Lookup_Result;
        result.status = .FOUND;
        result.type = generation.generator.type_def_bool;
        result.rendered_name = "bool";
        return result;
    }
    integer, recognized := parse_c_keyword_type(*generation.c_integer_profile, name);
    result: Type_Lookup_Result;
    if !recognized {
        result.status = .ABSENT;
        return result;
    }
    result.status = .FOUND;
    result.type = c_graph_type_for_integer(generation, integer);
    result.rendered_name = c_integer_type_name(integer);
    return result;
}

set_graph_raw_value :: (generation: *Generator_State, literal: *Literal, value: string) -> bool {
    if !generation.success || !literal return false;
    literal.raw_value = copy_graph_string(generation, value);
    return generation.success;
}

freeze_graph_string :: (generation: *Generator_State, value: *string) -> bool {
    // Empty views have no bytes to retain, even if they are one-past-end.
    if !value || value.count == 0 return true;
    existing, valid := find_graph_string_custody(generation, value.*);
    if !valid return false;
    if existing return true;
    owned := copy_graph_string(generation, value.*);
    if !generation.success return false;
    value.* = owned;
    return true;
}

freeze_declaration_text :: (generation: *Generator_State, declaration: *Declaration) -> bool {
    generation.frozen_declaration_visits += 1;
    return freeze_graph_string(generation, *declaration.name)
        && freeze_graph_string(generation, *declaration.output_name)
        && freeze_graph_string(generation, *declaration.foreign_name)
        && freeze_graph_string(generation, *declaration.comment.text)
        && freeze_graph_string(generation, *declaration.private_jai_type_alias);
}

// Only a global walk can establish coverage for a later selector. Its
// visited sets share one lifetime; invalidation retains no graph pointers.
Callback_Text_Walk :: struct {
    declarations, expressions, types: Address_Map;
}

clear_callback_text_walk :: (walk: *Callback_Text_Walk) {
    clear_address_map(*walk.types);
    clear_address_map(*walk.expressions);
    clear_address_map(*walk.declarations);
}

dispose_callback_text_walk :: (walk: *Callback_Text_Walk) {
    dispose_address_map(*walk.types);
    dispose_address_map(*walk.expressions);
    dispose_address_map(*walk.declarations);
}

freeze_callback_literal_text :: (
    generation: *Generator_State,
    additional_arguments: [] *Declaration = .[],
    scope: u64 = 0,
    branch: *Declaration = null,
    // An observed selector may borrow the previous global walk's visited
    // set. Cut off those subgraphs even when reached through fresh arguments.
    covered: *Address_Map = null,
    // Supply an empty, caller-owned walk only for a global acquisition.
    walk: *Callback_Text_Walk = null,
) -> bool {
    if !generation.success return false;
    pending_declarations: [..] *Declaration;
    pending_declarations.allocator = generation.allocator;
    defer array_free(pending_declarations);
    pending_expressions: [..] *Expression;
    pending_expressions.allocator = generation.allocator;
    defer array_free(pending_expressions);
    pending_types: [..] *CType;
    pending_types.allocator = generation.allocator;
    defer array_free(pending_types);
    local: Callback_Text_Walk;
    if !walk walk = *local;
    defer if walk == *local dispose_callback_text_walk(*local);
    walk.declarations.allocator = generation.allocator;
    walk.expressions.allocator = generation.allocator;
    walk.types.allocator = generation.allocator;
    if branch {
        array_add(*pending_declarations, branch);
    } else if !covered {
        if scope observe_members(scope, *generation.generator.global_scope.members);
        for generation.generator.global_scope.members array_add(*pending_declarations, it);
    }
    for additional_arguments array_add(*pending_declarations, it);
    while pending_declarations.count || pending_expressions.count || pending_types.count {
        while pending_declarations.count {
            declaration := pending_declarations[pending_declarations.count - 1];
            pending_declarations.count -= 1;
            if !declaration || (scope && map_contains(*walk.declarations, declaration)) continue;
            if covered && map_contains(covered, declaration) continue;
            if scope && basic_observe_range(scope, declaration, size_of(C_Kind), DECLARATION_MARKER)
                && declaration != branch continue;
            visit := map_visit(*walk.declarations, declaration);
            if visit == .REPEAT continue;
            if visit == .FAILED {
                report_error(generation, "Bindings_Generator: could not track callback declaration roots.");
                return false;
            }
            if !freeze_declaration_text(generation, declaration) return false;
            if scope observe_declaration(scope, declaration);
            if declaration.type array_add(*pending_types, declaration.type);
            if declaration.expression array_add(*pending_expressions, declaration.expression);
            if declaration.kind == .STRUCT {
                if scope observe_members(scope, *(cast(*Struct) declaration).declarations);
                for (cast(*Struct) declaration).declarations array_add(*pending_declarations, it);
            } else if declaration.kind == .ENUM {
                if scope observe_members(scope, *(cast(*Enum) declaration).enumerates);
                for (cast(*Enum) declaration).enumerates array_add(*pending_declarations, it);
            } else if declaration.kind == .NAMESPACE {
                if scope observe_members(scope, *(cast(*Namespace) declaration).declarations);
                for (cast(*Namespace) declaration).declarations array_add(*pending_declarations, it);
            } else if declaration.kind == .FUNCTION && declaration.type && declaration.type.type_of_function {
                for declaration.type.type_of_function.arguments array_add(*pending_declarations, it);
            }
        }
        if !pending_expressions.count {
            if !pending_types.count continue;
            type := pending_types[pending_types.count - 1];
            pending_types.count -= 1;
            if !type || (scope && map_contains(*walk.types, type)) continue;
            if scope && basic_observe_range(scope, type,
                cast(u64) *type.unsupported_spelling - cast(u64) type, TYPE_MARKER) continue;
            visit := map_visit(*walk.types, type);
            if visit == .REPEAT continue;
            if visit == .FAILED {
                report_error(generation, "Bindings_Generator: could not track callback type syntax.");
                return false;
            }
            if !freeze_graph_string(generation, *type.unsupported_spelling) return false;
            if scope {
                basic_observe_range(scope, *type.unsupported_spelling, size_of(string), 0);
                observe_elements(scope, type.template_instantiation_params.data, type.template_instantiation_params.count);
            }
            if type.pointer_to array_add(*pending_types, type.pointer_to);
            if type.array_element_type array_add(*pending_types, type.array_element_type);
            if type.type_of_struct array_add(*pending_declarations, cast(*Declaration) type.type_of_struct);
            if type.type_of_enum array_add(*pending_declarations, cast(*Declaration) type.type_of_enum);
            if type.type_of_typedef array_add(*pending_declarations, cast(*Declaration) type.type_of_typedef);
            if type.type_of_function {
                function_type := type.type_of_function;
                if scope {
                    basic_observe_range(scope, function_type, size_of(Function_Type), 0);
                    observe_elements(scope, function_type.arguments.data, function_type.arguments.count);
                }
                if function_type.return_type array_add(*pending_types, function_type.return_type);
                for function_type.arguments array_add(*pending_declarations, it);
            }
            for type.template_instantiation_params array_add(*pending_types, it);
            continue;
        }
        expression := pending_expressions[pending_expressions.count - 1];
        pending_expressions.count -= 1;
        if !expression || (scope && map_contains(*walk.expressions, expression)) continue;
        if scope && basic_observe_range(scope, expression, size_of(Expression), EXPRESSION_MARKER) continue;
        visit := map_visit(*walk.expressions, expression);
        if visit == .REPEAT continue;
        if visit == .FAILED {
            report_error(generation, "Bindings_Generator: could not track callback expression nodes.");
            return false;
        }
        extent := size_of(Expression);
        if expression.kind == {
            case .LITERAL;
                extent = size_of(Literal);
                literal := cast(*Literal) expression;
                if !freeze_graph_string(generation, *literal.raw_value) return false;
            case .IDENTIFIER;
                extent = size_of(Identifier);
                identifier := cast(*Identifier) expression;
                if !freeze_graph_string(generation, *identifier.name) return false;
            case .PARENTHESES;
                extent = size_of(Parentheses);
                array_add(*pending_expressions, (cast(*Parentheses) expression).inner);
            case .UNARY_OPERATOR;
                extent = size_of(Unary_Operator);
                unary := cast(*Unary_Operator) expression;
                if !freeze_graph_string(generation, *unary.operation) return false;
                array_add(*pending_expressions, unary.operand);
            case .BINARY_OPERATOR;
                extent = size_of(Binary_Operator);
                binary := cast(*Binary_Operator) expression;
                if !freeze_graph_string(generation, *binary.operation) return false;
                array_add(*pending_expressions, binary.left);
                array_add(*pending_expressions, binary.right);
            case .TYPE_CAST;
                extent = size_of(Type_Cast);
                type_cast := cast(*Type_Cast) expression;
                if !freeze_graph_string(generation, *type_cast.type_name) return false;
                array_add(*pending_expressions, type_cast.operand);
            case .STRUCT_LITERAL;
                extent = size_of(Struct_Literal);
                struct_literal := cast(*Struct_Literal) expression;
                if struct_literal.struct_type array_add(*pending_types, struct_literal.struct_type);
                if scope observe_elements(scope, struct_literal.arguments.data, struct_literal.arguments.count);
                for struct_literal.arguments array_add(*pending_expressions, it);
        }
        if scope && extent > size_of(Expression) {
            basic_observe_range(scope, expression + 1, cast(u64) (extent - size_of(Expression)), 0);
        }
    }
    return generation.success;
}

// generate_enums_from_macros_with_prefixes: macro constants named PREFIX_*
// become the values of an enum named PREFIX.
collect_macro_enums :: (generation: *Generator_State) {
    if !generation.success return;
    options := *generation.generator.options;
    if !options.generate_enums_from_macros_with_prefixes.count return;
    state := *generation.parse;

    for prefix: options.generate_enums_from_macros_with_prefixes {
        prefix_values: [..] C_Prefix_Value;
        prefix_values.allocator = generation.allocator;
        defer array_free(prefix_values);
        has_negative := false;
        has_unsigned_high := false;
        for macro: state.macros {
            if macro.decl_flags & .OMIT_FROM_OUTPUT continue;
            if !begins_with(macro.name, prefix) || macro.name.count == prefix.count continue;
            value := evaluate_c_macro_integer(generation, macro);
            if !generation.success return;
            if value.status != .VALUE {
                if value.status == .UNSUPPORTED || value.status == .INVALID
                    report_unsupported(generation, "Keeping macro % outside generated enum %: %.", macro.name, prefix, value.reason);
                continue;
            }
            if value.is_float || value.is_pointer || value.is_string {
                report_unsupported(
                    generation,
                    "Keeping macro % outside generated enum %: its value is not an integer.",
                    macro.name,
                    prefix,
                );
                continue;
            }
            if value.value.type.is_signed {
                if c_integer_signed_value(value.value) < 0 has_negative = true;
            } else if value.value.bits > cast(u64) S64_MAX has_unsigned_high = true;
            if !add_graph_items(generation, *prefix_values, .{macro = macro, value = value.value}) return;
        }
        if !prefix_values.count continue;
        if has_negative && has_unsigned_high {
            report_unsupported(generation, "Keeping macros with prefix % as constants: their values have no common 64-bit Jai enum backing.", prefix);
            continue;
        }

        use_unsigned := has_unsigned_high;
        backing := ifx use_unsigned then generation.generator.type_def_u64 else generation.generator.type_def_s64;
        enum_type := new_graph_object(generation, Enum);
        if !enum_type return;
        enum_type.kind = .ENUM;
        name := trim_right(prefix, "_");
        enum_type.name = name;
        enum_type.output_name = name;
        enum_type.location = prefix_values[0].macro.location;
        enum_type.type = backing;
        if use_unsigned enum_type.flags |= .IS_UNSIGNED;
        if options.mimic_spacing_flags & .ENUM enum_type.flags |= .MIMIC_SPACING;
        enum_info := register_declaration(generation, cast(*Declaration) enum_type);
        if !enum_info return;
        first_info := info_of(generation, prefix_values[0].macro);
        if !first_info return;
        enum_info.start_line = first_info.start_line;
        enum_info.end_line = enum_info.start_line;
        enum_info.source_index = first_info.source_index;

        // Construct all members before making the enum visible or omitting an
        // original macro. A failure leaves every source macro independently printable.
        for * prefix_values {
            entry := it;
            member := new_graph_object(generation, Declaration);
            if !member return;
            member.kind = .DECLARATION;
            member.name = entry.macro.name;
            member.output_name = entry.macro.output_name;
            member.location = entry.macro.location;
            member.parent = cast(*Declaration) enum_type;
            member.type = backing;
            literal := new_graph_object(generation, Literal);
            if !literal return;
            literal.literal_kind = .INTEGER;
            payload := c_enum_payload_text(generation, entry.value);
            if !generation.success || !set_graph_raw_value(generation, literal, payload) return;
            member.expression = cast(*Expression) literal;
            member_info := register_declaration(generation, member);
            macro_info := register_declaration(generation, entry.macro);
            if !member_info || !macro_info return;
            member_info.start_line = macro_info.start_line;
            member_info.end_line = macro_info.end_line;
            member_info.has_enum_constant = true;
            member_info.enum_constant = entry.value;
            member_info.enum_source_type = entry.value.type;
            member_info.enum_preview = copy_operation_string(generation, literal.raw_value);
            member_info.source_macro_owner = entry.macro;
            if macro_info.has_source_input
                member_info.source_context = macro_info.source_context;
            if !generation.success || !add_graph_items(generation, *enum_type.enumerates, member) return;
            entry.member = member;
            if !record_source_preview(generation, member_info, literal) return;
        }
        if !map_set(*state.placed, enum_type, enum_type) {
            report_error(generation, "Bindings_Generator: could not store generated enum placement.");
            return;
        }
        if !add_graph_items(generation, *generation.generator.global_scope.members, cast(*Declaration) enum_type) return;
        for prefix_values {
            macro_info := info_of(generation, it.macro);
            if !macro_info return;
            macro_info.enum_source_type = it.value.type;
            projection := new_graph_object(generation, Literal);
            if !projection return;
            projection.literal_kind = .ENUM;
            projection.enum_type = enum_type;
            projection.enum_value = it.member;
            it.macro.expression = cast(*Expression) projection;
            macro_info.enum_projection_member = it.member;
            if !record_source_projection(generation, macro_info, cast(*Expression) projection) return;
            it.macro.decl_flags |= .OMIT_FROM_OUTPUT;
        }
    }
}

C_Prefix_Value :: struct {
    macro: *Declaration;
    value: C_Integer_Value;
    member: *Declaration;
}

c_enum_payload_text :: (generation: *Generator_State, value: C_Integer_Value) -> string {
    value = c_integer_normalize(value);
    if value.type.is_signed return c_integer_signed_jai_value(generation, c_integer_signed_value(value));
    return format_operation_string(
        generation, "0x%", formatInt(value.bits, base = 16, digits_per_comma = 0),
    );
}
