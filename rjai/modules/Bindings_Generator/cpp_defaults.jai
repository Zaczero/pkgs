// Copying a C++ value across a call and constructing one from a default
// argument are distinct operations. Only the latter needs a proven body.
#scope_module

cpp_copy_or_move_constructor :: (member: CXCursor) -> bool {
    return clang_CXXConstructor_isCopyConstructor(member) != 0 || clang_CXXConstructor_isMoveConstructor(member) != 0;
}

// Itanium C++ ABI §1.1: non-trivial copy, move or destruction, or no
// non-deleted copy/move constructor, changes call transport. A normal value
// constructor alone does not. Admit a closed subset with implicit trivial
// copies; the record planner independently checks the emitted Jai layout.
cpp_record_has_value_abi :: (
    generation: *Generator_State, kind: CXCursorKind, type: CXType, members: [] CXCursor,
) -> bool {
    if clang_isPODType(type) != 0 {
        // A POD can still lack a usable transfer. Any declared copy/move
        // constructor or move assignment suppresses the implicit fallback.
        implicit_copy := true;
        declared_copy_or_move := false;
        for member: members {
            if member.kind == .Constructor && cpp_copy_or_move_constructor(member) {
                implicit_copy = false;
                if clang_CXXMethod_isDeleted(member) == 0 declared_copy_or_move = true;
            }
            if member.kind == .CXXMethod && clang_CXXMethod_isMoveAssignmentOperator(member) != 0 implicit_copy = false;
            if member.kind == .Destructor && clang_CXXMethod_isDeleted(member) != 0 return false;
        }
        return implicit_copy || declared_copy_or_move;
    }

    if !generation.parse.linux_cpp_value_abi || kind != .StructDecl return false;
    has_constructor := false;
    size: s64;
    alignment: s64;
    for member: members {
        if member.kind == {
            case .FieldDecl;
                field := clang_getCanonicalType(clang_getCursorType(member));
                if clang_Cursor_isBitField(member) != 0 || clang_getCXXAccessSpecifier(member) != .Public
                    || clang_isVolatileQualifiedType(field) != 0 || clang_isConstQualifiedType(field) != 0 return false;
                bytes := clang_Type_getSizeOf(field);
                if field.kind == .Float {
                    if !generation.c_float_profile.binary32 return false;
                } else if field.kind != .Pointer {
                    _, integer := c_primitive_integer_type(field, bytes);
                    if !integer return false;
                }
                natural := clang_Type_getAlignOf(field);
                offset, valid := c_align_up(size, natural);
                if !valid || bytes <= 0 || clang_Cursor_getOffsetOfField(member) != offset * 8 return false;
                size = offset + bytes;
                alignment = max(alignment, natural);
            case .Constructor;
                if cpp_copy_or_move_constructor(member) return false;
                has_constructor = true;
            case .CXXMethod;
                if clang_CXXMethod_isVirtual(member) != 0 || cursor_spelling(generation, member) == "operator=" return false;
            case .CXXAccessSpecifier; continue;
            case; return false;
        }
    }
    total, valid := c_align_up(size, alignment);
    return has_constructor && valid && clang_Type_getSizeOf(type) == total && clang_Type_getAlignOf(type) == alignment;
}

// Reference binding and lvalue-to-rvalue conversion appear as unexposed
// single-child nodes. Never search descendants of a different expression.
cpp_unwrap_expression :: (generation: *Generator_State, expression: CXCursor) -> CXCursor {
    while expression.kind == .UnexposedExpr {
        children := children_of(generation, expression);
        if children.count != 1 return .{};
        expression = children[0];
    }
    return expression;
}

checked_cpp_constructor :: (
    generation: *Generator_State, info: *Declaration_Info, record: *Struct,
) -> *Function {
    if !record || !record.type || record.type.unsupported_spelling || record.flags
        || record.decl_flags & (.IS_ANONYMOUS | .IS_FORWARD_DECLARATION) return null;
    target := clang_getCanonicalType(info.source_type);
    if target.kind == .LValueReference {
        target = clang_getPointeeType(target);
        if clang_isConstQualifiedType(target) == 0 || clang_isVolatileQualifiedType(target) != 0 return null;
    }
    if target.kind != .Record return null;
    call := cpp_unwrap_expression(generation, initializer_expression(info.source_initializer_cursor));
    if call.kind != .CallExpr return null;
    selected := clang_getCursorReferenced(call);
    if selected.kind != .Constructor return null;
    constructor := clang_getCursorDefinition(selected);
    if constructor.kind != .Constructor || clang_Cursor_isVariadic(constructor) != 0 return null;
    owner := clang_getCursorSemanticParent(constructor);
    if cx_type_declaration_owner(generation, owner, true) != cast(*Declaration) record return null;
    arity := cast(s64) clang_Cursor_getNumArguments(call);
    if arity <= 0 || arity != clang_Cursor_getNumArguments(constructor) return null;
    // libclang presents the parameters, then (MemberRef, initializer)
    // pairs, then the body. A skipped body is not proof of an empty body.
    children := children_of(generation, constructor);
    if children.count != 3 * arity + 1 return null;
    body := children[3 * arity];
    if body.kind != .CompoundStmt || children_of(generation, body).count return null;
    for index: 0..arity - 1 {
        argument := clang_Cursor_getArgument(call, cast(u32) index);
        parameter := children[index];
        member := children[arity + 2 * index];
        expression := cpp_unwrap_expression(generation, children[arity + 2 * index + 1]);
        if parameter.kind != .ParmDecl || member.kind != .MemberRef || expression.kind != .DeclRefExpr
            || clang_equalCursors(clang_getCursorReferenced(expression), parameter) == 0 return null;
        field := clang_getCursorReferenced(member);
        if field.kind != .FieldDecl || clang_Cursor_getOffsetOfField(field) != index * 32
            || clang_getCursorType(field).kind != .Float
            || clang_equalTypes(clang_getCursorType(field), clang_getCursorType(parameter)) == 0
            || clang_equalTypes(clang_getCursorType(argument), clang_getCursorType(parameter)) == 0 return null;
    }
    declaration := find_by_usr(generation, cursor_usr(generation, selected));
    if !declaration || declaration.kind != .FUNCTION || declaration.parent != cast(*Declaration) record return null;
    return cast(*Function) declaration;
}

cpp_constructor_projection :: (
    generation: *Generator_State, bindings: *Current_Bindings, declaration: *Declaration, info: *Declaration_Info,
    signature: *string = null,
) -> *Expression, string {
    constructor := info.source_constructor;
    if !constructor || !constructor.type || !constructor.type.type_of_function
        || source_type_witness_for_declaration(generation, cast(*Declaration) constructor).kind == .Invalid
        || !constructor.parent || constructor.parent.kind != .STRUCT
        || source_type_witness_for_declaration(generation, declaration).kind == .Invalid
        return null, "lost the checked C++ constructor or formal type";
    owner := constructor.parent;
    record := cast(*Struct) owner;
    target := ifx declaration.type.pointer_to then declaration.type.pointer_to else declaration.type;
    if target.type_of_struct != record || !record.type || record.type.unsupported_spelling || record.flags
        || record.parents.count || record.virtual_functions.count || record.template_type_params.count
        || source_type_witness_for_declaration(generation, owner).kind == .Invalid
        return null, "C++ constructor no longer matches the formal record";
    tokens := c_source_token_range_view(generation, info.source_tokens);
    expanded_tokens: [..] Macro_Token;
    expanded_tokens.allocator = generation.allocator;
    defer array_free(expanded_tokens);
    expanded := expand_c_token_sequence(generation, tokens, "", *expanded_tokens, bindings, record_signature = true);
    if expanded.status != .VALUE return null, expanded.reason;
    if expanded_tokens.count < 4 || expanded_tokens[0].text != owner.name || expanded_tokens[1].text != "("
        || expanded_tokens[expanded_tokens.count - 1].text != ")"
        return null, "expected a direct call of the checked C++ constructor";
    if signature signature.* = expanded.source_signature;
    return source_compound_fields(generation, bindings, info, expanded_tokens, expanded.source_signature,
        owner, record, 2, info.source_context);
}

// Omitted records can be supplied by an enclosing module. Positional defaults
// require the same leading fields in order; trailing aliases (#overlay) are OK.
print_external_cpp_record_check :: (
    generation: *Generator_State, builder: *String_Builder, record: *Struct,
    info: *Declaration_Info, wrote_helper: *bool,
) -> bool {
    if !wrote_helper.* {
        wrote_helper.* = true;
        append(builder, #string CHECK_FLOAT_RECORD
__bindings_generator_float_record_matches :: (actual: Type, names: [] string) -> bool {
    if (cast(*Type_Info) actual).type != .STRUCT return false;
    info := cast(*Type_Info_Struct) actual;
    if info.textual_flags & .UNION || info.members.count < names.count return false;
    matched: s64;
    for member: info.members {
        if matched == names.count break;
        if member.flags & .CONSTANT continue;
        if member.name != names[matched] || member.offset_in_bytes != matched * 4 || member.type != type_info(float32) return false;
        if member.flags & (.OVERLAY | .IMPORTED) return false;
        matched += 1;
    }
    return matched == names.count;
}
CHECK_FLOAT_RECORD
        );
    }
    name := record.output_name;
    print_to_builder(builder, "#assert #exists(%), \"Supply omitted C++ record %.\";\n", name, name);
    print_to_builder(builder, "#assert size_of(%) == % && align_of(%) == %;\n", name, info.source_size, name, info.source_alignment);
    print_to_builder(builder, "#assert #run __bindings_generator_float_record_matches(%, .[", name);
    index := 0;
    for field: record.declarations {
        if field && field.kind == .FUNCTION continue;
        member := info_of(generation, field);
        if !field || !member || member.offset_in_bits != index * 32 || field.type != generation.generator.type_def_float
            || field.decl_flags & .OMIT_FROM_OUTPUT || field.name != field.output_name {
            report_error(generation, "Bindings_Generator: external C++ record % lost its original float fields.", name);
            return false;
        }
        if index append(builder, ", ");
        print_to_builder(builder, "\"%\"", field.name);
        index += 1;
    }
    if index * 4 != info.source_size {
        report_error(generation, "Bindings_Generator: external C++ record % no longer covers its layout.", name);
        return false;
    }
    print_to_builder(builder, "]), \"Expected the original ordered float fields of %.\";\n", name);
    return generation.success && !builder.failed;
}
