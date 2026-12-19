// Prints the declaration tree as Jai.

// Appends the Jai spelling of a C type.
print_type_to_builder :: (builder: *String_Builder, type: *CType, parent_decl: *Declaration = null) {
    print_retained_type(builder, type, parent_decl, null);
}

#scope_module

type_name_in_view :: (type: *CType, bindings: *Current_Bindings) -> string {
    if !type return "";
    if type.type_of_typedef return type.type_of_typedef.output_name;
    if type.type_of_struct  return type.type_of_struct.output_name;
    if type.type_of_enum    return type.type_of_enum.output_name;
    builder: String_Builder;
    builder.allocator = temp;
    defer free_buffers(*builder);
    print_retained_type(*builder, type, null, bindings);
    return finish_builder_with_allocator(*builder, temp);
}

print_retained_type :: (
    builder: *String_Builder, type: *CType, parent_decl: *Declaration, bindings: *Current_Bindings,
) {
    // Retained names use public visibility, not emission's external type grants.
    state: Type_Print_State;
    state.generator = context.generator;
    state.bindings = current_global_view(bindings, state.generator);
    defer dispose_type_print_state(*state);
    print_type_to_builder_with_state(builder, type, parent_decl, *state);
}

Type_Print_State :: struct {
    generator: *Generator;
    generation: *Generator_State;
    bindings: *Current_Bindings;
    records: *Prepared_C_Record_Builder;
    macro_plan: *Generation_Draft;
    owned_bindings: Current_Bindings;
    owns_bindings: bool;
    prepared_cast_names: *Address_Map;
    lookup_scope: string;
    failed: bool;
}

operation_type_print_state :: (
    generation: *Generator_State,
    bindings: *Current_Bindings = null,
    prepared_cast_names: *Address_Map = null,
    records: *Prepared_C_Record_Builder = null,
    macro_plan: *Generation_Draft = null,
) -> Type_Print_State {
    return .{
        generator = generation.generator,
        generation = generation,
        bindings = bindings,
        records = records,
        macro_plan = macro_plan,
        prepared_cast_names = prepared_cast_names,
    };
}

report_type_print_error :: (
    state: *Type_Print_State,
    builder: *String_Builder,
    message: string,
) {
    state.failed = true;
    builder.failed = true;
    if state.generation report_error(state.generation, "%", message);
    else log_error("%", message);
}

dispose_type_print_state :: (state: *Type_Print_State) {
    if state.owns_bindings current_bindings_dispose(*state.owned_bindings);
    state.bindings = null;
    state.owns_bindings = false;
}

ensure_type_print_bindings :: (state: *Type_Print_State, builder: *String_Builder) -> bool {
    if state.bindings return true;
    if !state.generator {
        return false;
    }
    built := current_bindings_build(*state.owned_bindings, state.generator.global_scope.members, context.allocator, state.generator);
    if !built.succeeded {
        current_bindings_dispose(*state.owned_bindings);
        state.failed = true;
        builder.failed = true;
        if state.generation report_error(
            state.generation, "Bindings_Generator: retained type lookup allocation failed: %", built.cause,
        );
        else log_error("Bindings_Generator: retained type lookup allocation failed: %", built.cause);
        return false;
    }
    state.bindings = *state.owned_bindings;
    state.owns_bindings = true;
    return true;
}

report_type_lookup_failure :: (
    state: *Type_Print_State,
    builder: *String_Builder,
    result: Type_Lookup_Result,
    c_name: string,
) {
    message := ifx result.status == .ALLOCATION_FAILED
        then tprint("Bindings_Generator: retained type lookup allocation failed: %", result.cause)
        else ifx result.status == .BLOCKED
        then tprint("Bindings_Generator: retained cast target % is present but omitted.", c_name)
        else ifx result.status == .AMBIGUOUS
        then tprint("Bindings_Generator: retained cast target % has multiple current owners.", c_name)
        else ifx result.status == .MALFORMED
        then ifx result.cause
            then tprint("Bindings_Generator: retained cast target % is not admissible: %.", c_name, result.cause)
            else tprint("Bindings_Generator: retained cast target % has a cyclic or unsupported type owner.", c_name)
        else tprint("Bindings_Generator: retained cast target % has no current canonical type owner.", c_name);
    report_type_print_error(state, builder, message);
}

print_named_type_reference :: (generation: *Generator_State, builder: *String_Builder, owner: *Declaration, name: string) {
    if owner.decl_flags & .OMIT_FROM_OUTPUT {
        info := external_type_owner(generation, owner);
        if info && !info.external_check_requested {
            info.external_check_requested = true;
            array_add(*generation.external_checks, owner);
        }
    }
    append(builder, name);
}

print_type_to_builder_with_state :: (builder: *String_Builder, type: *CType, parent_decl: *Declaration, state: *Type_Print_State) {
    generator := state.generator;
    if !type                                { append(builder, "void"); return; }
    if generator {
        if type == generator.type_def_jai_string { append(builder, "string"); return; }
        if type == generator.type_def_va_list    { append(builder, "*void"); return; }
        if type == generator.type_def_void       { append(builder, "void"); return; }
        if type == generator.type_def_bool       { append(builder, "bool"); return; }
    }
    if type.unsupported_spelling && type.pointer_to {
        print_to_builder(
            builder, "*void /* % */", type.unsupported_spelling,
        );
        return;
    }
    if type.unsupported_spelling && type.type_of_function {
        report_type_print_error(
            state, builder,
            tprint(
                "Bindings_Generator: unsupported C callable form % cannot be rendered as a Jai callable.",
                type.unsupported_spelling,
            ),
        );
        return;
    }

    if type.type_of_typedef {
        print_named_type_reference(state.generation, builder, cast(*Declaration) type.type_of_typedef, type.type_of_typedef.output_name);
        return;
    }
    if type.type_of_enum {
        e := type.type_of_enum;
        if e.output_name && !(e.flags & .IS_ANONYMOUS) append(builder, e.output_name);
        else print_type_to_builder_with_state(builder, e.type, parent_decl, state);
        return;
    }
    if type.type_of_struct {
        s := type.type_of_struct;
        if s.output_name && !(s.decl_flags & .IS_ANONYMOUS)
            && (s.decl_flags & .IS_FORWARD_DECLARATION) && !s.declarations.count
        {
            append(builder, s.output_name);
            return;
        }
        if state.generation && state.records {
            record := prepare_c_record(state.records, s);
            if !record || !record.layout_valid {
                if record report_prepared_c_record_failure(
                    state.generation, builder, record,
                );
                else if state.generation.success
                    report_error(
                        state.generation,
                        "Bindings_Generator: a selected anonymous record has no physical layout plan.",
                    );
                state.failed = true;
                builder.failed = true;
                return;
            }
            if record.body_owner_name && record.body_owner != parent_decl {
                append(builder, record.body_owner_name);
                return;
            }
        } else if state.generator {
            if !ensure_type_print_bindings(state, builder) return;
            owner := retained_record_body_owner(state.bindings, s);
            if owner && owner != parent_decl {
                append(builder, owner.output_name);
                return;
            }
        }
        if s.output_name && !(s.decl_flags & .IS_ANONYMOUS)
            print_named_type_reference(state.generation, builder, cast(*Declaration) s, s.output_name);
        else print_inline_struct(builder, s, state);
        return;
    }
    if type.type_of_function {
        append(builder, "#type ");
        print_function_signature_with_state(builder, type.type_of_function, type.type_of_function.arguments, state);
        append(builder, " #c_call");
        return;
    }
    if type.pointer_to {
        if state.generator {
            pointee_owner: *Declaration;
            if type.pointer_to.type_of_typedef
                pointee_owner = cast(*Declaration) type.pointer_to.type_of_typedef;
            else if type.pointer_to.type_of_struct
                pointee_owner = cast(*Declaration) type.pointer_to.type_of_struct;
            else if type.pointer_to.type_of_enum
                pointee_owner = cast(*Declaration) type.pointer_to.type_of_enum;
            if pointee_owner {
                if !ensure_type_print_bindings(state, builder) return;
                if current_c_type_reference(
                    state.generation, state.bindings, pointee_owner,
                ).status != .FOUND
                {
                    append(builder, "*void");
                    return;
                }
            }
        }
        if type.pointer_to.type_of_typedef && comment_only_typedef(
            state.bindings, cast(*Declaration) type.pointer_to.type_of_typedef,
        ) {
            append(builder, "*void");
            return;
        }
        // An unsupported by-value form does not erase the identity of an
        // emitted record when it is only the target of a pointer.
        if type.pointer_to.unsupported_spelling && !(type.pointer_to.type_of_struct
            && state.bindings && retained_record_body_owner(state.bindings, type.pointer_to.type_of_struct))
        {
            print_to_builder(
                builder, "*void /* % */",
                type.pointer_to.unsupported_spelling,
            );
            return;
        }
        // A Jai procedure type is already a pointer.
        if !type.pointer_to.type_of_function append(builder, "*");
        print_type_to_builder_with_state(builder, type.pointer_to, parent_decl, state);
        return;
    }
    if type.array_element_type {
        print_to_builder(builder, "[%] ", type.array_num_elements);
        print_type_to_builder_with_state(builder, type.array_element_type, parent_decl, state);
        return;
    }
    if type.number_flags {
        append(builder, number_type_name(type.number_flags));
        return;
    }
    if type.unsupported_spelling {
        if type.size > 0 && type.alignment == 1 {
            print_to_builder(
                builder, "[%] u8 /* % */", type.size, type.unsupported_spelling,
            );
        } else {
            report_type_print_error(
                state, builder,
                tprint(
                    "Bindings_Generator: C type % has no exact standalone Jai storage form.",
                    type.unsupported_spelling,
                ),
            );
        }
        return;
    }
    append(builder, "void");
}

retained_record_body_owner :: (
    bindings: *Current_Bindings,
    record: *Struct,
) -> *Declaration {
    if !bindings || !record return null;
    if bindings.globals return retained_record_body_owner(bindings.globals, record);
    declaration := cast(*Declaration) record;
    if !(declaration.decl_flags & .IS_ANONYMOUS)
        && declaration.output_name
        && current_bindings_lookup_owner(bindings, declaration).status == .FOUND
    {
        return declaration;
    }
    for bindings.rows {
        row := it;
        candidate := row.declaration;
        if row.blocked || !candidate || candidate.kind != .TYPEDEF
            || !candidate.output_name
        {
            continue;
        }
        typedef := cast(*Typedef) candidate;
        if typedef.flags != 0 continue;
        underlying := find_underlying_type(typedef.type);
        if underlying && underlying.type_of_struct == record return candidate;
    }
    return null;
}

print_type_to_builder_for_generation :: (
    builder: *String_Builder,
    type: *CType,
    parent_decl: *Declaration,
    generation: *Generator_State,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
    use: C_Type_Use,
) -> bool {
    if !generation.success return false;
    result := classify_c_type_with_records(
        generation, bindings, records, type, use, parent_decl,
    );
    if !generation.success return false;
    if result.representation == .UNSUPPORTED_REQUIRED {
        report_c_type_failure(generation, use, parent_decl, result);
        builder.failed = true;
        return false;
    }
    if c_type_is_storage_use(use) && result.representation == .LAYOUT_STORAGE
        && type && type.pointer_to
    {
        if c_target_pointer_geometry_matches(
            generation, type.size, type.alignment,
        ) {
            // Retain the pointer slot's exact geometry without exposing its
            // unsupported pointee as a callable or typed value.
            append(builder, "*void");
            return !builder.failed;
        }
        result.representation = .UNSUPPORTED_REQUIRED;
        if result.reason == .NONE result.reason = .INVALID_LAYOUT;
        report_c_type_failure(generation, use, parent_decl, result);
        builder.failed = true;
        return false;
    }
    state := operation_type_print_state(
        generation, bindings, records = records, macro_plan = macro_plan,
    );
    defer dispose_type_print_state(*state);
    print_type_to_builder_with_state(builder, type, parent_decl, *state);
    return generation.success && !builder.failed;
}

// Two strings as one, in temporary storage.
concatenate :: (a: string, b: string) -> string {
    builder: String_Builder;
    builder.allocator = temp;
    defer free_buffers(*builder);
    append(*builder, a);
    append(*builder, b);
    return finish_builder_with_allocator(*builder, temp);
}

number_type_name :: (flags: Number_Flags) -> string {
    if flags & .FLOAT return ifx flags & ._64BIT then "float64" else "float32";
    signed := (flags & .SIGNED) != 0;
    if flags & ._8BIT  return ifx signed then "s8"  else "u8";
    if flags & ._16BIT return ifx signed then "s16" else "u16";
    if flags & ._32BIT return ifx signed then "s32" else "u32";
    if flags & ._64BIT return ifx signed then "s64" else "u64";
    return "void";
}

argument_name :: (argument: *Declaration, index: s64) -> string {
    if argument.output_name return argument.output_name;
    if argument.name        return argument.name;
    return tprint("unknown%", index);
}

print_function_signature :: (builder: *String_Builder, type: *Function_Type, arguments: [] *Declaration, variadic_name := "__args") {
    state: Type_Print_State;
    state.generator = context.generator;
    defer dispose_type_print_state(*state);
    print_function_signature_with_state(builder, type, arguments, *state, variadic_name);
}

print_function_signature_with_state :: (builder: *String_Builder, type: *Function_Type, arguments: [] *Declaration, state: *Type_Print_State, variadic_name := "__args") {
    append(builder, "(");
    for arguments {
        if it_index append(builder, ", ");
        print_to_builder(builder, "%: ", argument_name(it, it_index));
        print_type_to_builder_with_state(builder, it.type, it, state);
        if it.expression {
            append(builder, " = ");
            previous_scope := state.lookup_scope;
            if state.generation {
                info := info_of(state.generation, it);
                if info state.lookup_scope = info.source_context.lookup_scope;
            }
            print_expression_with_state(builder, it.expression, state);
            state.lookup_scope = previous_scope;
        }
    }
    if type.flags & .VARIADIC {
        if arguments.count append(builder, ", ");
        print_to_builder(builder, "%: ..Any", variadic_name);
    }
    append(builder, ") -> ");
    print_type_to_builder_with_state(builder, type.return_type, null, state);
}

print_record_open :: (builder: *String_Builder, is_union: bool, flags: Declaration_Flags) {
    append(builder, ifx is_union then "union" else "struct");
    if flags & .TYPE_INFO_NONE append(builder, " #type_info_none");
    if flags & .TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS
        append(builder, " #type_info_procedures_are_void_pointers");
    append(builder, " {");
}

print_inline_struct :: (builder: *String_Builder, s: *Struct, state: *Type_Print_State) {
    if state.generation && state.records {
        plan := prepare_c_record(state.records, s);
        if !plan || !plan.layout_valid {
            if plan report_prepared_c_record_failure(state.generation, builder, plan);
            else if state.generation.success
                report_error(state.generation, "Bindings_Generator: anonymous C record has no physical layout plan.");
            state.failed = true;
            builder.failed = true;
            return;
        }
        print_record_open(builder, plan.is_union, s.decl_flags);
        append(builder, "\n");
        if !print_prepared_c_record_body(
            state.generation, builder, plan, "    ", state.bindings, state.records,
            state.macro_plan,
        ) {
            state.failed = true;
            return;
        }
        append(builder, "}");
        return;
    }
    print_record_open(builder, (s.flags & .IS_UNION) != 0, s.decl_flags);
    for s.declarations {
        if it.decl_flags & .OMIT_FROM_OUTPUT || it.kind != .DECLARATION continue;
        print_to_builder(builder, " %: ", it.output_name);
        print_type_to_builder_with_state(builder, it.type, it, state);
        append(builder, ";");
    }
    append(builder, " }");
}

struct_type_prints_inline :: (s: *Struct) -> bool {
    return !s.output_name || (s.decl_flags & .IS_ANONYMOUS) != 0;
}

emitted_c_type_is_function_alias :: (type: *Emitted_C_Type) -> bool {
    current := emitted_c_unalias(type);
    return current && current.kind == .FUNCTION;
}

print_emitted_c_function_signature :: (
    generation: *Generator_State,
    builder: *String_Builder,
    function: Emitted_C_Function_Type,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
    indent: string,
    allow_private_owner: bool,
) -> bool {
    append(builder, "#type (");
    for function.arguments {
        if it_index append(builder, ", ");
        name := ifx it.output_name then it.output_name else it.name;
        if !name name = format_operation_string(generation, "unknown%", it_index);
        if !generation.success return false;
        print_to_builder(builder, "%: ", name);
        if !print_emitted_c_type_syntax(
            generation, builder, it.type, .C_PARAMETER, bindings, records,
            it.source, macro_plan, indent, allow_private_owner,
        ) return false;
    }
    if function.flags & .VARIADIC {
        if function.arguments.count append(builder, ", ");
        append(builder, "__args: ..Any");
    }
    append(builder, ") -> ");
    if !print_emitted_c_type_syntax(
        generation, builder, function.return_type, .C_RESULT, bindings, records,
        null, macro_plan, indent, allow_private_owner,
    ) return false;
    append(builder, " #c_call");
    return generation.success && !builder.failed;
}

print_emitted_c_type_syntax :: (
    generation: *Generator_State,
    builder: *String_Builder,
    type: *Emitted_C_Type,
    use: C_Type_Use,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    declaration: *Declaration,
    macro_plan: *Generation_Draft,
    indent: string,
    allow_private_owner: bool,
) -> bool {
    if !generation.success || !type {
        builder.failed = true;
        return false;
    }
    if type.kind == .JAI_STRING && use == .JAI_WRAPPER_VALUE {
        append(builder, "string");
        return true;
    }
    if type.kind == .VOID {
        append(builder, "void");
        return true;
    }
    if type.kind == .BOOLEAN {
        append(builder, "bool");
        return true;
    }
    if type.kind == .NUMBER {
        append(builder, number_type_name(type.data.number_flags));
        return true;
    }
    if type.kind == .UNSUPPORTED {
        builder.failed = true;
        return false;
    }
    if type.kind == .POINTER {
        pointee := type.data.pointer_to;
        direct_function := emitted_c_type_is_function_alias(pointee);
        pointee_use := ifx emitted_c_type_is_callable(pointee)
            then C_Type_Use.CALLABLE else C_Type_Use.OBJECT_POINTEE;
        pointee_result := classify_emitted_c_type_for_use(
            generation, bindings, records, pointee, pointee_use, declaration,
        );
        if pointee_result.representation == .OPAQUE_POINTEE {
            append(builder, "*void");
            return true;
        }
        if pointee_result.representation == .UNSUPPORTED_REQUIRED {
            report_c_type_failure(generation, pointee_use, declaration, pointee_result);
            builder.failed = true;
            return false;
        }
        if !direct_function append(builder, "*");
        return print_emitted_c_type_syntax(
            generation, builder, pointee,
            ifx direct_function then .CALLABLE else .OBJECT_POINTEE,
            bindings, records, declaration, macro_plan, indent, allow_private_owner,
        );
    }
    if type.kind == .ARRAY {
        print_to_builder(builder, "[%] ", type.data.array.count);
        return print_emitted_c_type_syntax(
            generation, builder, type.data.array.element, .OBJECT_STORAGE,
            bindings, records, declaration, macro_plan, indent, allow_private_owner,
        );
    }
    if type.kind == .FUNCTION {
        return print_emitted_c_function_signature(
            generation, builder, type.data.function, bindings, records,
            macro_plan, indent, allow_private_owner,
        );
    }
    if type.kind == .NOMINAL {
        nominal := type.data.nominal;
        if nominal.kind == .TYPEDEF {
            owner_status := ifx bindings
                then current_c_type_reference(generation, bindings, nominal.declaration)
                else type_lookup_found(nominal.declaration);
            if owner_status.status == .FOUND && nominal.output_name {
                print_named_type_reference(generation, builder, nominal.declaration, nominal.output_name);
            } else if allow_private_owner {
                print_emitted_c_type_syntax(
                    generation, builder, nominal.underlying, use, bindings, records,
                    declaration, macro_plan, indent, true,
                );
            } else {
                report_c_type_failure(
                    generation, use, declaration,
                    .{
                        representation = .UNSUPPORTED_REQUIRED,
                        cause_type = type.source_identity,
                        reason = .MISSING_OWNER,
                        path = nominal.output_name,
                        failure_declaration = declaration,
                    },
                );
                builder.failed = true;
            }
            return !builder.failed;
        }
        if nominal.kind == .ENUM {
            enum_owner := cast(*Enum) nominal.declaration;
            owner_status := ifx bindings
                then current_bindings_lookup_owner(bindings, nominal.declaration)
                else type_lookup_found(nominal.declaration);
            if enum_owner.flags & .IS_ANONYMOUS || enum_owner.decl_flags & .IS_ANONYMOUS
                || !nominal.output_name || owner_status.status != .FOUND
            {
                if allow_private_owner || enum_owner.flags & .IS_ANONYMOUS
                    || enum_owner.decl_flags & .IS_ANONYMOUS || !nominal.output_name
                {
                    print_emitted_c_type_syntax(
                        generation, builder, nominal.underlying, use, bindings,
                        records, declaration, macro_plan, indent, allow_private_owner,
                    );
                } else {
                    result := classify_emitted_c_type_for_use(
                        generation, bindings, records, type, use, declaration,
                    );
                    report_c_type_failure(generation, use, declaration, result);
                    builder.failed = true;
                }
            } else {
                if use == .C_PARAMETER || use == .OBJECT_STORAGE {
                    alias := integer_enum_substitution(generation, declaration, type);
                    if alias alias.emitted_integer_enum = nominal.declaration;
                }
                append(builder, nominal.output_name);
            }
            return !builder.failed;
        }
        if nominal.kind == .STRUCT {
            record := nominal.record;
            if records && nominal.declaration {
                terminal := map_find(
                    *records.by_record,
                    cast(*void) nominal.declaration,
                );
                if terminal record = cast(*Prepared_C_Record) terminal;
            }
            owner_status := ifx bindings
                then current_c_type_reference(generation, bindings, nominal.declaration)
                else type_lookup_found(nominal.declaration);
            if nominal.output_name && owner_status.status == .FOUND
                && !(nominal.declaration.decl_flags & .IS_ANONYMOUS)
                && !(record && record.body_owner_name)
            {
                print_named_type_reference(generation, builder, nominal.declaration, nominal.output_name);
                return true;
            }
            if record && record.body_owner_name
                && record.body_owner != declaration
            {
                append(builder, record.body_owner_name);
                return true;
            }
            if !allow_private_owner && owner_status.status != .FOUND {
                result := classify_emitted_c_type_for_use(
                    generation, bindings, records, type, use, declaration,
                );
                report_c_type_failure(generation, use, declaration, result);
                builder.failed = true;
                return false;
            }
            if !record || !record.layout_valid {
                builder.failed = true;
                return false;
            }
            print_record_open(builder, record.is_union, nominal.declaration.decl_flags);
            append(builder, "\n");
            if !print_prepared_c_record_body(
                generation, builder, record, concatenate(indent, "    "),
                bindings, records, macro_plan, allow_private_owner,
            ) return false;
            append(builder, indent);
            append(builder, "}");
            return !builder.failed;
        }
    }
    builder.failed = true;
    return false;
}

print_expression :: (builder: *String_Builder, expression: *Expression) {
    state: Type_Print_State;
    state.generator = context.generator;
    defer dispose_type_print_state(*state);
    print_expression_with_state(builder, expression, *state);
}

print_expression_with_state :: (builder: *String_Builder, expression: *Expression, state: *Type_Print_State) {
    if expression.kind == {
        case .LITERAL;
            literal := cast(*Literal) expression;
            // Authored raw text wins; enum edges supply only an absent value.
            if literal.raw_value append(builder, literal.raw_value);
            else if literal.literal_kind == .ENUM {
                member := literal.enum_value;
                owner := enum_member_owner(member);
                if !owner || literal.enum_type != owner || !member.output_name
                    || member.decl_flags & .OMIT_FROM_OUTPUT
                {
                    report_type_print_error(
                        state, builder,
                        "Bindings_Generator: empty-raw enum Literal has no current printable member edge.",
                    );
                } else {
                    print_declaration_reference(builder, member);
                }
            }
            else report_type_print_error(state, builder, "Bindings_Generator: Literal has no printable raw value or enum owner.");
        case .IDENTIFIER;
            identifier := cast(*Identifier) expression;
            target := identifier.declaration;
            if state.generation {
                if !ensure_type_print_bindings(state, builder) return;
                selected := current_bindings_select_identifier(state.bindings, identifier);
                if selected.status != .FOUND {
                    report_type_lookup_failure(state, builder, selected, identifier.name);
                    return;
                }
                target = selected.declaration;
            }
            if target print_declaration_reference(builder, target);
            else {
                append(builder, identifier.name);
            }
        case .PARENTHESES;
            append(builder, "(");
            print_expression_with_state(builder, (cast(*Parentheses) expression).inner, state);
            append(builder, ")");
        case .UNARY_OPERATOR;
            unary := cast(*Unary_Operator) expression;
            append(builder, unary.operation);
            print_expression_with_state(builder, unary.operand, state);
        case .BINARY_OPERATOR;
            binary := cast(*Binary_Operator) expression;
            print_operand_with_state(builder, binary.left, binary.operation, state);
            print_to_builder(builder, " % ", binary.operation);
            print_operand_with_state(builder, binary.right, binary.operation, state);
        case .TYPE_CAST;
            type_cast := cast(*Type_Cast) expression;
            target_name: string;
            planned: *void;
            has_planned: bool;
            if state.prepared_cast_names
                planned, has_planned = map_find(state.prepared_cast_names, expression);
            if has_planned {
                target_name = (cast(*string) planned).*
            } else if state.generation {
                selected_target: *Type_Cast_Target;
                for state.generation.info.keys {
                    if !it continue;
                    info := cast(*Declaration_Info) state.generation.info.values[it_index];
                    selected_target = find_type_cast_target(info, expression);
                    if selected_target break;
                }
                if selected_target {
                    target_name = selected_target.rendered_name;
                } else if ensure_type_print_bindings(state, builder) {
                    resolved := resolve_c_cast_target(
                        state.generation,
                        state.bindings,
                        type_cast.type_name,
                        state.lookup_scope,
                    );
                    if resolved.status == .FOUND target_name = resolved.rendered_name;
                    else report_type_lookup_failure(state, builder, resolved, type_cast.type_name);
                }
            } else if !state.generator {
                target_name = type_cast.type_name;
            } else if ensure_type_print_bindings(state, builder) {
                resolved := current_bindings_resolve_type(state.bindings, type_cast.type_name);
                if resolved.status == .FOUND {
                    // Lookup establishes a name, not whether its layout-only
                    // representation is a valid target for a value cast.
                    type := resolved.declaration.type;
                    while type {
                        if type.unsupported_spelling {
                            report_type_print_error(state, builder, tprint(
                                "Bindings_Generator: retained cast target % has unsupported form %.",
                                type_cast.type_name, type.unsupported_spelling,
                            ));
                            return;
                        }
                        if !type.type_of_typedef break;
                        type = type.type_of_typedef.type;
                    }
                    target_name = resolved.declaration.output_name;
                } else report_type_lookup_failure(state, builder, resolved, type_cast.type_name);
            } else {
                if !builder.failed {
                    builder.failed = true;
                    log_error("Bindings_Generator: retained cast target % has no current Generator graph.", type_cast.type_name);
                }
            }
            if !target_name {
                builder.failed = true;
                return;
            }
            print_to_builder(builder, "cast(%) ", target_name);
            print_operand_with_state(builder, type_cast.operand, "", state);
        case .STRUCT_LITERAL;
            struct_literal := cast(*Struct_Literal) expression;
            append(builder, ".{");
            for struct_literal.arguments {
                if it_index append(builder, ", ");
                print_expression_with_state(builder, it, state);
            }
            append(builder, "}");
    }
}

Captured_Expression_Print_Task_Kind :: enum u8 {
    NODE;
    TEXT;
}

Captured_Expression_Print_Task :: struct {
    kind: Captured_Expression_Print_Task_Kind;
    node_index: s64;
    text: string;
}

push_captured_expression_text :: (
    tasks: *[..] Captured_Expression_Print_Task,
    text: string,
) {
    array_add(tasks, .{kind = .TEXT, text = text});
}

push_captured_expression_node :: (
    generation: *Generator_State,
    snapshot: *Expression_Snapshot,
    tasks: *[..] Captured_Expression_Print_Task,
    expression: *Expression,
) -> bool {
    if !snapshot || !expression {
        report_error(generation, "Bindings_Generator: a captured expression child is missing.");
        return false;
    }
    node_pointer, found := map_find(
        *snapshot.by_expression, cast(*void) expression,
    );
    if !found || !node_pointer {
        report_error(generation, "Bindings_Generator: a captured expression child has no retained node.");
        return false;
    }
    node := cast(*Expression_Snapshot_Node) node_pointer;
    if node.index < 0 || node.index >= snapshot.nodes.count {
        report_error(generation, "Bindings_Generator: a captured expression node index is invalid.");
        return false;
    }
    array_add(tasks, .{kind = .NODE, node_index = node.index});
    return true;
}

push_captured_expression_operand :: (
    generation: *Generator_State,
    snapshot: *Expression_Snapshot,
    tasks: *[..] Captured_Expression_Print_Task,
    expression: *Expression,
    operation: string,
) -> bool {
    if !expression return false;
    node_pointer, found := map_find(
        *snapshot.by_expression, cast(*void) expression,
    );
    if !found || !node_pointer {
        report_error(generation, "Bindings_Generator: a captured expression operand has no retained node.");
        return false;
    }
    node := cast(*Expression_Snapshot_Node) node_pointer;
    wrap := node.kind == .BINARY_OPERATOR && node.operation != operation;
    if wrap push_captured_expression_text(tasks, ")");
    if !push_captured_expression_node(
        generation, snapshot, tasks, expression,
    ) return false;
    if wrap push_captured_expression_text(tasks, "(");
    return true;
}

print_function_emission_expression :: (
    generation: *Generator_State,
    builder: *String_Builder,
    emission: *Prepared_Function_Emission,
    argument: *Function_Emission_Argument,
    snapshot: *Expression_Snapshot,
) -> bool {
    if !generation.success || !emission || !argument || !snapshot
        || !snapshot.nodes.count
    {
        if generation.success
            report_error(generation, "Bindings_Generator: selected default has no captured expression product.");
        builder.failed = true;
        return false;
    }
    if argument.external_start < 0 || argument.external_count < 0
        || argument.external_start > emission.external_definitions.count
        || argument.external_count
            > emission.external_definitions.count - argument.external_start
    {
        report_error(generation, "Bindings_Generator: selected default has an invalid external-definition range.");
        builder.failed = true;
        return false;
    }

    tasks: [..] Captured_Expression_Print_Task;
    tasks.allocator = generation.allocator;
    defer array_free(tasks);
    array_add(*tasks, .{kind = .NODE, node_index = 0});
    while tasks.count && generation.success && !builder.failed {
        task := tasks[tasks.count - 1];
        tasks.count -= 1;
        if task.kind == .TEXT {
            append(builder, task.text);
            continue;
        }
        if task.node_index < 0 || task.node_index >= snapshot.nodes.count {
            report_error(generation, "Bindings_Generator: a selected default refers to an invalid expression node.");
            builder.failed = true;
            return false;
        }
        node := snapshot.nodes[task.node_index];
        if node.index != task.node_index {
            report_error(generation, "Bindings_Generator: a selected default expression index is inconsistent.");
            builder.failed = true;
            return false;
        }
        if node.child_start < 0 || node.child_count < 0
            || node.child_start > snapshot.children.count
            || node.child_count > snapshot.children.count - node.child_start
        {
            report_error(generation, "Bindings_Generator: a selected default has an invalid child range.");
            builder.failed = true;
            return false;
        }

        if node.kind == {
            case .LITERAL;
                if node.raw_value {
                    append(builder, node.raw_value);
                } else if node.literal_kind == .ENUM && node.enum_value
                    && node.enum_owner == node.enum_type
                    && node.enum_value_output_name
                    && !(node.enum_value_flags & .OMIT_FROM_OUTPUT)
                {
                    if node.enum_owner_flags & .IS_ANONYMOUS
                        || node.enum_owner_declaration_flags & .IS_ANONYMOUS
                        || !node.enum_owner_output_name
                    {
                        append(builder, node.enum_value_output_name);
                    } else {
                        print_to_builder(
                            builder, "%.%", node.enum_owner_output_name,
                            node.enum_value_output_name,
                        );
                    }
                } else {
                    report_error(
                        generation,
                        "Bindings_Generator: captured Literal has no printable raw value or selected enum owner.",
                    );
                    builder.failed = true;
                }
            case .IDENTIFIER;
                selected := node.identifier_selected_declaration;
                external: *Function_Emission_External;
                if selected {
                    for *candidate, index: emission.external_definitions {
                        if index >= argument.external_start
                            && index < argument.external_start + argument.external_count
                            && candidate.declaration == selected
                        {
                            external = candidate;
                            break;
                        }
                    }
                }
                if !selected || !external || !external.output_name {
                    report_error(
                        generation,
                        "Bindings_Generator: captured identifier % has no selected printable external definition.",
                        node.identifier_name,
                    );
                    builder.failed = true;
                } else if external.parent
                    && external.parent_kind == .ENUM
                    && !external.parent_enum_anonymous
                    && !(external.parent_flags & .IS_ANONYMOUS)
                    && external.parent_output_name
                {
                    print_to_builder(
                        builder, "%.%", external.parent_output_name,
                        external.output_name,
                    );
                } else {
                    append(builder, external.output_name);
                }
            case .PARENTHESES;
                if node.child_count != 1 {
                    report_error(generation, "Bindings_Generator: a captured parenthesized expression has the wrong child count.");
                    builder.failed = true;
                    continue;
                }
                child := snapshot.children[node.child_start];
                push_captured_expression_text(*tasks, ")");
                if !push_captured_expression_node(
                    generation, snapshot, *tasks, child,
                ) return false;
                push_captured_expression_text(*tasks, "(");
            case .UNARY_OPERATOR;
                if node.child_count != 1 {
                    report_error(generation, "Bindings_Generator: a captured unary expression has the wrong child count.");
                    builder.failed = true;
                    continue;
                }
                child := snapshot.children[node.child_start];
                append(builder, node.operation);
                if !push_captured_expression_node(
                    generation, snapshot, *tasks, child,
                ) return false;
            case .BINARY_OPERATOR;
                if node.child_count != 2 {
                    report_error(generation, "Bindings_Generator: a captured binary expression has the wrong child count.");
                    builder.failed = true;
                    continue;
                }
                left := snapshot.children[node.child_start];
                right := snapshot.children[node.child_start + 1];
                if !push_captured_expression_operand(
                    generation, snapshot, *tasks, right, node.operation,
                ) return false;
                push_captured_expression_text(*tasks, " ");
                push_captured_expression_text(*tasks, node.operation);
                push_captured_expression_text(*tasks, " ");
                if !push_captured_expression_operand(
                    generation, snapshot, *tasks, left, node.operation,
                ) return false;
            case .TYPE_CAST;
                if node.child_count != 1 {
                    report_error(generation, "Bindings_Generator: a captured cast expression has the wrong child count.");
                    builder.failed = true;
                    continue;
                }
                selected_cast: *Function_Type_Owner_Snapshot;
                for *candidate: emission.type_owners {
                    if candidate.expression == node.expression
                        && candidate.source_context.lookup_scope
                            == argument.source_context.lookup_scope
                    {
                        selected_cast = candidate;
                        break;
                    }
                }
                if !selected_cast || selected_cast.status != .FOUND
                    || !selected_cast.rendered_name
                {
                    report_error(
                        generation,
                        "Bindings_Generator: captured cast % has no selected printable target.",
                        node.type_name,
                    );
                    builder.failed = true;
                    continue;
                }
                print_to_builder(
                    builder, "cast(%) ", selected_cast.rendered_name,
                );
                if !push_captured_expression_operand(
                    generation, snapshot, *tasks,
                    snapshot.children[node.child_start], "",
                ) return false;
            case .STRUCT_LITERAL;
                append(builder, ".{");
                push_captured_expression_text(*tasks, "}");
                child_index := node.child_count;
                while child_index > 0 {
                    child_index -= 1;
                    if !push_captured_expression_node(
                        generation, snapshot, *tasks,
                        snapshot.children[node.child_start + child_index],
                    ) return false;
                    if child_index > 0
                        push_captured_expression_text(*tasks, ", ");
                }
            case;
                report_error(generation, "Bindings_Generator: captured default has an unsupported expression form.");
                builder.failed = true;
        }
    }
    return generation.success && !builder.failed;
}

emitted_function_return_is_void :: (type: *Emitted_C_Type) -> bool {
    if !type return true;
    if type.kind == .VOID return true;
    if type.kind == .NOMINAL {
        nominal := type.data.nominal;
        if nominal.kind == .TYPEDEF
            return emitted_function_return_is_void(nominal.underlying);
    }
    return false;
}

print_function_emission_signature :: (
    generation: *Generator_State,
    builder: *String_Builder,
    emission: *Prepared_Function_Emission,
    selected_use: Function_Emission_Use_Index,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    plan: *Generation_Draft,
    omit_void_return := false,
    reference_wrapper := false,
) -> bool {
    if !generation.success || !selected_use.owner
        || selected_use.value < 0
        || selected_use.value >= selected_use.owner.function_uses.count
    {
        if generation.success
            report_error(generation, "Bindings_Generator: selected signature has no captured function use.");
        builder.failed = true;
        return false;
    }
    use := selected_use.owner.function_uses[selected_use.value];
    if use.mode == .INNER_WRAPPER_CALL || !use.function_type_form
        || use.function_type_form.kind != .FUNCTION
    {
        report_error(generation, "Bindings_Generator: captured wrapper signature has no emitted function type.");
        builder.failed = true;
        return false;
    }
    arguments := function_emission_arguments(generation, selected_use);
    if !generation.success return false;
    signature := use.function_type_form.data.function;
    if signature.arguments.count != arguments.count {
        report_error(generation, "Bindings_Generator: captured function signature and argument ranges disagree.");
        builder.failed = true;
        return false;
    }
    foreign := use.mode == .FOREIGN_DECLARATION && !reference_wrapper;
    argument_use := ifx foreign then C_Type_Use.C_PARAMETER else .JAI_WRAPPER_VALUE;
    return_use := ifx foreign
        then C_Type_Use.C_RESULT else .JAI_WRAPPER_VALUE;

    append(builder, "(");
    for index: 0..arguments.count - 1 {
        argument := arguments[index];
        selected_argument := signature.arguments[index];
        if index append(builder, ", ");
        print_to_builder(builder, "%: ", selected_argument.output_name);
        parameter := selected_argument.type;
        if reference_wrapper && argument.reference_default {
            if parameter.kind != .POINTER {
                report_error(generation, "Bindings_Generator: C++ reference % lost its pointer ABI.", argument.name);
                return false;
            }
            parameter = parameter.data.pointer_to;
            if !require_emitted_c_type(generation, bindings, records, parameter, argument_use, argument.declaration) return false;
        }
        if !print_emitted_c_type_syntax(
            generation, builder, parameter, argument_use,
            bindings, records, argument.declaration, plan, "", false,
        ) return false;
        if use.mode == .FOREIGN_DECLARATION && argument.expression && !(foreign && argument.reference_default) {
            append(builder, " = ");
            if argument.has_source_value {
                append(builder, argument.prepared_default_raw);
            } else if argument.expression_snapshot {
                if !print_function_emission_expression(
                    generation, builder, emission, *argument,
                    argument.expression_snapshot,
                ) return false;
            } else {
                report_error(
                    generation,
                    "Bindings_Generator: captured default for % has no expression product.",
                    argument.name,
                );
                builder.failed = true;
                return false;
            }
        }
    }
    if signature.flags & .VARIADIC {
        if arguments.count append(builder, ", ");
        append(builder, "__args: ..Any");
    }
    append(builder, ")");
    if !omit_void_return || !emitted_function_return_is_void(
        signature.return_type,
    ) {
        append(builder, " -> ");
        if !print_emitted_c_type_syntax(
            generation, builder, signature.return_type, return_use, bindings,
            records, cast(*Declaration) emission.function, plan, "", false,
        ) return false;
    }
    return generation.success && !builder.failed;
}

print_expression_for_generation :: (
    generation: *Generator_State,
    builder: *String_Builder,
    expression: *Expression,
    plan: *Generation_Draft,
    lookup_scope: string = "",
    records: *Prepared_C_Record_Builder = null,
) {
    state := operation_type_print_state(
        generation,
        prepared_cast_names = *plan.cast_names_by_expression,
        records = records,
        macro_plan = plan,
    );
    state.lookup_scope = lookup_scope;
    defer dispose_type_print_state(*state);
    print_expression_with_state(builder, expression, *state);
}

print_declaration_reference :: (builder: *String_Builder, declaration: *Declaration) {
    owner := enum_member_owner(declaration);
    if owner && owner.output_name && !(owner.flags & .IS_ANONYMOUS) && !(owner.decl_flags & .IS_ANONYMOUS) {
        print_to_builder(builder, "%.%", owner.output_name, declaration.output_name);
    } else append(builder, declaration.output_name);
}

print_macro_expression :: (
    generation: *Generator_State,
    builder: *String_Builder,
    expression: *Expression,
    info: *Declaration_Info,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
) {
    if expression.kind == {
        case .LITERAL;
            literal := cast(*Literal) expression;
            if !literal.raw_value && literal.literal_kind == .ENUM && literal.enum_value print_declaration_reference(builder, literal.enum_value);
            else print_expression(builder, expression);
        case .IDENTIFIER;
            identifier := cast(*Identifier) expression;
            selected := current_bindings_select_identifier(bindings, identifier);
            if selected.status == .ALLOCATION_FAILED {
                report_error(generation, selected.cause);
                return;
            }
            if selected.status != .FOUND || !selected.declaration {
                report_error(generation, "Bindings_Generator: published macro lost its identifier target.");
                return;
            }
            print_declaration_reference(builder, selected.declaration);
        case .PARENTHESES;
            append(builder, "(");
            print_macro_expression(
                generation, builder, (cast(*Parentheses) expression).inner,
                info, bindings, records, macro_plan,
            );
            append(builder, ")");
        case .UNARY_OPERATOR;
            unary := cast(*Unary_Operator) expression;
            append(builder, unary.operation);
            print_macro_expression(
                generation, builder, unary.operand, info, bindings, records,
                macro_plan,
            );
        case .BINARY_OPERATOR;
            binary := cast(*Binary_Operator) expression;
            print_macro_operand(
                generation, builder, binary.left, binary.operation, info,
                bindings, records, macro_plan,
            );
            print_to_builder(builder, " % ", binary.operation);
            print_macro_operand(
                generation, builder, binary.right, binary.operation, info,
                bindings, records, macro_plan,
            );
        case .TYPE_CAST;
            type_cast := cast(*Type_Cast) expression;
            target := find_type_cast_target(info, expression);
            if !target {
                report_error(generation, "Bindings_Generator: published macro lost its cast target.");
                return;
            }
            target_name := target.rendered_name;
            if !target_name || !target.type {
                report_error(generation, "Bindings_Generator: C cast target has no Jai type spelling.");
                return;
            }
            print_to_builder(builder, "cast(%) ", target_name);
            print_macro_operand(
                generation, builder, type_cast.operand, "", info, bindings,
                records, macro_plan,
            );
        case .STRUCT_LITERAL;
            struct_literal := cast(*Struct_Literal) expression;
            print_type_to_builder_for_generation(
                builder, struct_literal.struct_type, null, generation, bindings,
                records, macro_plan, .OBJECT_STORAGE,
            );
            append(builder, ".{");
            for struct_literal.arguments {
                if it_index append(builder, ", ");
                print_macro_expression(
                    generation, builder, it, info, bindings, records, macro_plan,
                );
            }
            append(builder, "}");
    }
}

print_macro_operand :: (
    generation: *Generator_State,
    builder: *String_Builder,
    operand: *Expression,
    operation: string,
    info: *Declaration_Info,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
) {
    if operand.kind == .BINARY_OPERATOR && (cast(*Binary_Operator) operand).operation != operation {
        append(builder, "(");
        print_macro_expression(
            generation, builder, operand, info, bindings, records, macro_plan,
        );
        append(builder, ")");
    } else {
        print_macro_expression(
            generation, builder, operand, info, bindings, records, macro_plan,
        );
    }
}

// C and Jai rank binary operators differently, so a nested operation keeps
// the grouping C gave it.
print_operand :: (builder: *String_Builder, operand: *Expression, operation: string) {
    state: Type_Print_State;
    state.generator = context.generator;
    defer dispose_type_print_state(*state);
    print_operand_with_state(builder, operand, operation, *state);
}

print_operand_with_state :: (builder: *String_Builder, operand: *Expression, operation: string, state: *Type_Print_State) {
    if operand.kind == .BINARY_OPERATOR && (cast(*Binary_Operator) operand).operation != operation {
        append(builder, "(");
        print_expression_with_state(builder, operand, state);
        append(builder, ")");
    } else {
        print_expression_with_state(builder, operand, state);
    }
}

Macro_Expression_State :: struct {
    expression: *Expression;
    type_value_allowed: bool;
}

Macro_Publication_Frame :: struct {
    declaration: *Declaration;
    expression_base: s64;
    invalid: bool;
    reported_failure: bool;
}

enum_member_owner :: (declaration: *Declaration) -> *Enum {
    if !declaration || declaration.kind != .DECLARATION return null;
    if !declaration.parent || declaration.parent.kind != .ENUM return null;
    owner := cast(*Enum) declaration.parent;
    for owner.enumerates if it == declaration return owner;
    return null;
}

emittable_enum_member :: (bindings: *Current_Bindings, declaration: *Declaration) -> Type_Lookup_Result {
    owner := enum_member_owner(declaration);
    if !owner || !declaration.output_name || declaration.decl_flags & .OMIT_FROM_OUTPUT return type_lookup_blocked();
    return current_bindings_lookup_owner(bindings, declaration);
}

macro_root_publication :: (generation: *Generator_State, bindings: *Current_Bindings, expression: *Expression) -> Macro_Publication_State {
    if !expression return .REJECTED;
    while expression && expression.kind == .PARENTHESES {
        expression = (cast(*Parentheses) expression).inner;
    }
    if expression && expression.kind == .IDENTIFIER {
        identifier := cast(*Identifier) expression;
        selected := current_bindings_select_identifier(bindings, identifier);
        if selected.status == .ALLOCATION_FAILED report_error(generation, selected.cause);
        if selected.status != .FOUND return .REJECTED;
        target := selected.declaration;
        if target.kind == .MACRO_DEFINITION {
            info := info_of(generation, target);
            if !info return .REJECTED;
            return info.macro_publication;
        }
        if enum_member_owner(target) return .PUBLISHED_VALUE;
        if target.kind == .TYPEDEF || target.kind == .STRUCT || target.kind == .ENUM
            return .PUBLISHED_TYPE;
        return .REJECTED;
    }
    return .PUBLISHED_VALUE;
}

reset_macro_publication :: (generation: *Generator_State) {
    for generation.parse.macros {
        info := info_of(generation, it);
        if !info continue;
        info.macro_publication = .UNSEEN;
        release_type_cast_targets(info, generation.allocator);
    }
    for generation.generator.global_scope.members {
        if it.kind != .MACRO_DEFINITION continue;
        info := info_of(generation, it);
        if !info continue;
        info.macro_publication = .UNSEEN;
        release_type_cast_targets(info, generation.allocator);
    }
}

push_macro_publication_frame :: (
    generation: *Generator_State,
    frames: *[..] Macro_Publication_Frame,
    expressions: *[..] Macro_Expression_State,
    declaration: *Declaration,
) -> bool {
    info := info_of(generation, declaration);
    if !info {
        report_error(generation, "Bindings_Generator: macro publication metadata is missing.");
        return false;
    }
    if declaration.decl_flags & .OMIT_FROM_OUTPUT {
        info.macro_publication = .REJECTED;
        return true;
    }
    if !declaration.expression {
        info.macro_publication = .REJECTED;
        report_unsupported(generation, "Skipping macro %: it has no value expression.", declaration.name);
        return true;
    }

    frame: Macro_Publication_Frame;
    frame.declaration = declaration;
    frame.expression_base = expressions.count;
    root: Macro_Expression_State;
    root.expression = declaration.expression;
    root.type_value_allowed = true;
    array_add(expressions, root);
    array_add(frames, frame);
    info.macro_publication = .ACTIVE;
    return true;
}

push_macro_expression :: (
    generation: *Generator_State,
    frames: *[..] Macro_Publication_Frame,
    expressions: *[..] Macro_Expression_State,
    frame_index: s64,
    expression: *Expression,
    type_value_allowed: bool,
) -> bool {
    if !expression {
        reject_macro_publication(generation, frames, frame_index, "it contains a missing expression child");
        return true;
    }
    state: Macro_Expression_State;
    state.expression = expression;
    state.type_value_allowed = type_value_allowed;
    array_add(expressions, state);
    return true;
}

emittable_struct_literal_type :: (bindings: *Current_Bindings, generation: *Generator_State, type: *CType) -> Type_Lookup_Result {
    if !type return type_lookup_malformed();
    declaration: *Declaration;
    if type.type_of_typedef {
        declaration = cast(*Declaration) type.type_of_typedef;
        result := current_bindings_resolve_declaration(bindings, declaration);
        if result.status != .FOUND return result;
        underlying := find_underlying_type(declaration.type);
        if !underlying || !underlying.type_of_struct return type_lookup_malformed();
        record := underlying.type_of_struct;
        if record.flags & .IS_UNION return type_lookup_malformed();
        if declaration.type.type_of_struct && struct_type_prints_inline(record) {
            // This emitted typedef owns the body printed inline;
            // the anonymous record needs no separate scope entry.
            ancestry := current_bindings_check_ancestors(bindings, cast(*Declaration) record);
            if ancestry.status != .FOUND return ancestry;
            return type_lookup_found(declaration);
        }
        return current_bindings_resolve_declaration(bindings, cast(*Declaration) record);
    } else if type.type_of_struct declaration = cast(*Declaration) type.type_of_struct;
    else return type_lookup_malformed();
    membership := current_c_type_reference(generation, bindings, declaration);
    if membership.status != .FOUND return membership;
    return current_type_owner_is_available(bindings, declaration);
}

reject_macro_publication :: (
    generation: *Generator_State,
    frames: *[..] Macro_Publication_Frame,
    frame_index: s64,
    reason: string,
    subject: string = "",
) {
    frame := *frames.data[frame_index];
    frame.invalid = true;
    if frame.reported_failure return;
    frame.reported_failure = true;
    if subject report_unsupported(generation, "Skipping macro %: % %.", frame.declaration.name, reason, subject);
    else report_unsupported(generation, "Skipping macro %: %.", frame.declaration.name, reason);
}

bind_macro_type_cast_target :: (generation: *Generator_State, bindings: *Current_Bindings, info: *Declaration_Info, expression: *Expression) -> Type_Lookup_Result {
    type_cast := cast(*Type_Cast) expression;
    source_context := info.source_context;
    result := resolve_c_cast_target(
        generation, bindings, type_cast.type_name, source_context.lookup_scope,
    );
    if result.status != .FOUND return result;
    if !result.type || !result.rendered_name || !generation.success {
        return type_lookup_malformed();
    }
    if !add_type_cast_target(
        generation, info, expression, result.declaration, result.rendered_name,
        type_cast.type_name, result.type, source_context,
    ) {
        return type_lookup_allocation_failed("could not allocate cast-target metadata.");
    }
    return result;
}

report_macro_dependency_cycle :: (
    generation: *Generator_State,
    frames: *[..] Macro_Publication_Frame,
    expressions: *[..] Macro_Expression_State,
    target: *Declaration,
) -> bool {
    cycle_start := -1;
    index: s64;
    while index < frames.count {
        if frames.data[index].declaration == target { cycle_start = index; break; }
        index += 1;
    }
    if cycle_start < 0 return false;

    path: String_Builder;
    path.allocator = generation.allocator;
    defer free_buffers(*path);
    append(*path, "Cyclic macro aliases: ");
    index = cycle_start;
    while index < frames.count {
        if index > cycle_start append(*path, " -> ");
        append(*path, frames.data[index].declaration.name);
        info := info_of(generation, frames.data[index].declaration);
        if info info.macro_publication = .REJECTED;
        index += 1;
    }
    print_to_builder(*path, " -> %", target.name);
    cycle_path := operation_builder_string(generation, *path);
    if generation.success report_unsupported(generation, "%", cycle_path);
    expressions.count = frames.data[cycle_start].expression_base;
    frames.count = cycle_start;
    return true;
}

resolve_macro_identifier :: (generation: *Generator_State, bindings: *Current_Bindings, macro: *Declaration, identifier: *Identifier) -> Type_Lookup_Result {
    selected := current_bindings_select_identifier(bindings, identifier);
    if contains(identifier.name, "::") {
        exact_source := current_source_enum_member(generation, bindings, identifier.name);
        if exact_source.status == .ALLOCATION_FAILED {
            report_error(generation, exact_source.cause);
            return exact_source;
        }
        if exact_source.status != .ABSENT selected = exact_source;
    }
    if selected.status == .ALLOCATION_FAILED {
        report_error(generation, selected.cause);
        return selected;
    }
    if selected.status == .AMBIGUOUS {
        named := current_bindings_lookup_qualified_name(bindings, identifier.name);
        if identifier.declaration && named.status == .FOUND && named.declaration != identifier.declaration {
            report_unsupported(generation, "Skipping macro %: identifier % has a prebound target that conflicts with its canonical C name.", macro.name, identifier.name);
        } else {
            report_unsupported(generation, "Skipping macro %: identifier % has multiple current C declarations.", macro.name, identifier.name);
        }
        return selected;
    }
    if selected.status == .BLOCKED {
        report_unsupported(generation, "Skipping macro %: identifier % refers to an omitted declaration.", macro.name, identifier.name);
        return selected;
    }
    if selected.status != .FOUND {
        report_unsupported(generation, "Skipping macro %: identifier % has no current canonical C declaration.", macro.name, identifier.name);
        return selected;
    }
    target := selected.declaration;
    if target.kind == .MACRO_DEFINITION {
        if !target.output_name {
            report_unsupported(generation, "Skipping macro %: referenced macro % is omitted or unplaced.", macro.name, target.name);
            return type_lookup_blocked();
        }
        return type_lookup_found(target);
    }
    enum_member := emittable_enum_member(bindings, target);
    if enum_member.status == .FOUND return type_lookup_found(target);
    if target.kind == .TYPEDEF || target.kind == .STRUCT || target.kind == .ENUM {
        type_owner := current_bindings_resolve_declaration(bindings, target);
        if type_owner.status == .FOUND return type_lookup_found(target);
        if type_owner.status == .ALLOCATION_FAILED report_error(generation, type_owner.cause);
        else if type_owner.cause report_unsupported(generation, "Skipping macro %: % (%).", macro.name, type_owner.cause, target.name);
        return type_owner;
    }
    report_unsupported(generation, "Skipping macro %: identifier % is not an emitted enum value or type.", macro.name, identifier.name);
    return type_lookup_malformed();
}

scan_macro_expression :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    frames: *[..] Macro_Publication_Frame,
    expressions: *[..] Macro_Expression_State,
    frame_index: s64,
    state: Macro_Expression_State,
) -> bool {
    expression := state.expression;
    if !expression {
        reject_macro_publication(generation, frames, frame_index, "it has a missing expression child");
        return true;
    }
    macro := frames.data[frame_index].declaration;
    info := info_of(generation, macro);
    if !info {
        report_error(generation, "Bindings_Generator: macro publication metadata is missing.");
        return false;
    }
    if expression.kind == {
        case .LITERAL;
            literal := cast(*Literal) expression;
            if literal.raw_value return true;
            if literal.literal_kind == .ENUM {
                owner := enum_member_owner(literal.enum_value);
                member_result := emittable_enum_member(bindings, literal.enum_value);
                if !owner || member_result.status != .FOUND
                    || (literal.enum_type && literal.enum_type != owner)
                {
                    reject_macro_publication(generation, frames, frame_index, "it refers to a missing or omitted enum member");
                }
            }
        case .IDENTIFIER;
            identifier := cast(*Identifier) expression;
            target_result := resolve_macro_identifier(generation, bindings, macro, identifier);
            if target_result.status != .FOUND {
                if target_result.status == .ALLOCATION_FAILED {
                    frames.data[frame_index].invalid = true;
                    frames.data[frame_index].reported_failure = true;
                    return false;
                }
                frames.data[frame_index].invalid = true;
                frames.data[frame_index].reported_failure = true;
                return true;
            }
            target := target_result.declaration;
            if target.kind != .MACRO_DEFINITION {
                type_value := target.kind == .TYPEDEF || target.kind == .STRUCT || target.kind == .ENUM;
                if !state.type_value_allowed && type_value {
                    reject_macro_publication(generation, frames, frame_index, "a type alias is used as a value", identifier.name);
                }
            }
        case .PARENTHESES;
            return push_macro_expression(generation, frames, expressions, frame_index, (cast(*Parentheses) expression).inner, state.type_value_allowed);
        case .UNARY_OPERATOR;
            return push_macro_expression(generation, frames, expressions, frame_index, (cast(*Unary_Operator) expression).operand, false);
        case .BINARY_OPERATOR;
            binary := cast(*Binary_Operator) expression;
            return push_macro_expression(generation, frames, expressions, frame_index, binary.right, false)
                && push_macro_expression(generation, frames, expressions, frame_index, binary.left, false);
        case .TYPE_CAST;
            dependency_result := macro_expression_dependency(bindings, expression);
            if dependency_result.status == .FOUND && dependency_result.declaration.kind == .MACRO_DEFINITION {
                dependency_info := info_of(generation, dependency_result.declaration);
                if !dependency_info {
                    report_error(generation, "Bindings_Generator: cast type-alias metadata is missing.");
                    return false;
                }
                if dependency_info.macro_publication == .UNSEEN || dependency_info.macro_publication == .ACTIVE
                    || dependency_info.macro_publication == .REJECTED return true;
                if dependency_info.macro_publication == .PUBLISHED_VALUE {
                    reject_macro_publication(generation, frames, frame_index, "a value alias is used as a cast type", dependency_result.declaration.name);
                    return true;
                }
            }
            target_result := bind_macro_type_cast_target(generation, bindings, info, expression);
            if target_result.status == .ALLOCATION_FAILED {
                report_error(generation, target_result.cause);
                frames.data[frame_index].invalid = true;
                frames.data[frame_index].reported_failure = true;
                return false;
            }
            if target_result.status != .FOUND {
                if target_result.status == .BLOCKED {
                    reject_macro_publication(generation, frames, frame_index, "it has an omitted cast target", (cast(*Type_Cast) expression).type_name);
                } else if target_result.status == .AMBIGUOUS {
                    reject_macro_publication(generation, frames, frame_index, "its cast target has multiple current owners", (cast(*Type_Cast) expression).type_name);
                } else if target_result.status == .MALFORMED {
                    if target_result.cause
                        reject_macro_publication(generation, frames, frame_index, "its cast target is not value-admissible", target_result.cause);
                    else
                        reject_macro_publication(generation, frames, frame_index, "its cast target has a cyclic or unsupported type owner", (cast(*Type_Cast) expression).type_name);
                } else {
                    reject_macro_publication(generation, frames, frame_index, "it has no current cast type owner", (cast(*Type_Cast) expression).type_name);
                }
                return true;
            }
            if !target_result.type || !target_result.rendered_name {
                report_error(generation, "Bindings_Generator: admitted macro cast has no exact target type.");
                return false;
            }
            return push_macro_expression(generation, frames, expressions, frame_index, (cast(*Type_Cast) expression).operand, false);
        case .STRUCT_LITERAL;
            struct_literal := cast(*Struct_Literal) expression;
            literal_type := emittable_struct_literal_type(bindings, generation, struct_literal.struct_type);
            if literal_type.status == .ALLOCATION_FAILED {
                report_error(generation, literal_type.cause);
                return false;
            }
            if literal_type.status != .FOUND {
                reject_macro_publication(generation, frames, frame_index, "it has no emitted canonical struct-literal type");
                return true;
            }
            index := struct_literal.arguments.count;
            while index > 0 {
                index -= 1;
                if !push_macro_expression(generation, frames, expressions, frame_index, struct_literal.arguments[index], false) return false;
            }
        case;
            reject_macro_publication(generation, frames, frame_index, "it contains an unsupported expression form");
    }
    return true;
}

prepare_macro_publications :: (generation: *Generator_State, bindings: *Current_Bindings) -> bool {
    members := generation.generator.global_scope.members;
    for generation.parse.macros {
        info := info_of(generation, it);
        if !info {
            report_error(generation, "Bindings_Generator: parsed macro metadata is missing.");
            return false;
        }
        info.macro_publication = .REJECTED;
        release_type_cast_targets(info, generation.allocator);
    }
    for members {
        if it.kind != .MACRO_DEFINITION continue;
        info := register_declaration(generation, it);
        if !info return false;
        if it.decl_flags & .OMIT_FROM_OUTPUT info.macro_publication = .REJECTED;
        else if !it.output_name {
            info.macro_publication = .REJECTED;
            report_unsupported(generation, "Skipping macro %: it has no printable output name.", it.name);
        } else if !it.expression {
            info.macro_publication = .REJECTED;
        } else info.macro_publication = .UNSEEN;
        release_type_cast_targets(info, generation.allocator);
    }

    frames: [..] Macro_Publication_Frame;
    frames.allocator = generation.allocator;
    defer array_free(frames);
    expressions: [..] Macro_Expression_State;
    expressions.allocator = generation.allocator;
    defer array_free(expressions);
    for macro: generation.parse.macros {
        info := info_of(generation, macro);
        if !info || info.macro_publication != .UNSEEN continue;
        if !prepare_source_macro_publication(generation, bindings, macro, info) return false;
    }
    for members {
        if it.kind != .MACRO_DEFINITION continue;
        info := info_of(generation, it);
        if !info {
            report_error(generation, "Bindings_Generator: macro publication metadata is missing.");
            return false;
        }
        if info.macro_publication != .UNSEEN continue;
        if !push_macro_publication_frame(generation, *frames, *expressions, it) return false;
        while frames.count {
            frame_index := frames.count - 1;
            if expressions.count == frames[frame_index].expression_base {
                macro := frames[frame_index].declaration;
                info := info_of(generation, macro);
                if !info {
                    report_error(generation, "Bindings_Generator: macro publication metadata is missing.");
                    return false;
                }
                if frames[frame_index].invalid info.macro_publication = .REJECTED;
                else {
                    publication := macro_root_publication(generation, bindings, macro.expression);
                    if publication != .PUBLISHED_VALUE && publication != .PUBLISHED_TYPE {
                        reject_macro_publication(generation, *frames, frame_index, "its root expression has no emitted value or type owner");
                        info.macro_publication = .REJECTED;
                    } else info.macro_publication = publication;
                }
                frames.count -= 1;
                continue;
            }

            expression_index := expressions.count - 1;
            state := expressions[expression_index];
            expressions.count -= 1;
            if !scan_macro_expression(generation, bindings, *frames, *expressions, frame_index, state) return false;
            if !generation.success return false;
            if frames[frame_index].invalid continue;
            dependency := macro_expression_dependency(bindings, state.expression);
            if dependency.status != .FOUND continue;
            target := dependency.declaration;
            target_info := info_of(generation, target);
            if !target_info {
                report_error(generation, "Bindings_Generator: referenced macro metadata is missing.");
                return false;
            }
            if target_info.macro_publication == .UNSEEN {
                if !push_macro_expression(generation, *frames, *expressions, frame_index, state.expression, state.type_value_allowed) return false;
                if !push_macro_publication_frame(generation, *frames, *expressions, target) return false;
            } else if target_info.macro_publication == .ACTIVE {
                if !report_macro_dependency_cycle(generation, *frames, *expressions, target) {
                    report_error(generation, "Bindings_Generator: active macro is absent from the publication stack.");
                    return false;
                }
                if !generation.success return false;
            } else if target_info.macro_publication == .REJECTED {
                reject_macro_publication(generation, *frames, frame_index, "it depends on an unpublished macro", target.name);
            } else if target_info.macro_publication == .PUBLISHED_TYPE
                && state.expression.kind == .IDENTIFIER && !state.type_value_allowed {
                reject_macro_publication(generation, *frames, frame_index, "a type alias is used as a value", (cast(*Identifier) state.expression).name);
            }
        }
        if !generation.success return false;
    }
    return generation.success;
}

is_printed :: (
    generation: *Generator_State,
    decl: *Declaration,
    plan: *Generation_Draft = null,
) -> bool {
    prefix_macro_fallback := plan && decl.kind == .MACRO_DEFINITION
        && prepared_prefix_macro_is_fallback(plan, decl);
    if decl.decl_flags & .OMIT_FROM_OUTPUT && !prefix_macro_fallback
        && !(plan && decl.kind == .ENUM
            && prepared_prefix_enum_is_omitted(plan, cast(*Enum) decl))
    {
        return false;
    }
    if decl.kind == .MACRO_DEFINITION {
        if prefix_macro_fallback return true;
        info := info_of(generation, decl);
        return info && (info.macro_publication == .PUBLISHED_VALUE || info.macro_publication == .PUBLISHED_TYPE);
    }
    if decl.parent && decl.parent.kind == .ENUM {
        parent := cast(*Enum) decl.parent;
        return !(decl.parent.decl_flags & .OMIT_FROM_OUTPUT)
            && !(plan && prepared_prefix_enum_is_omitted(plan, parent));
    }
    return true;
}

is_staged_body_owner :: (
    plan: *Generation_Draft,
    declaration: *Declaration,
) -> bool {
    if !plan || !declaration return false;
    for plan.body_owner_additions
        if it.owner == declaration return true;
    return false;
}

Macro_Root_Materialization :: struct {
    declaration: *Declaration;
    literal: *Literal;
    has_enum_constant: bool;
    enum_constant: C_Integer_Value;
}

Type_Cast_Materialization :: struct {
    expression: *Type_Cast;
    type_name: string;
}

Prefix_Enum_Backing_Materialization :: struct {
    enum_type: *Enum;
    backing: *CType;
    is_unsigned: bool;
    omit_enum: bool;
    fallback_start: s64;
    fallback_count: s64;
}

Prefix_Enum_Prepared_Value :: struct {
    macro: *Declaration;
    value: C_Integer_Result;
    member: *Declaration;
}

Prefix_Enum_Fallback_Macro :: struct {
    declaration: *Declaration;
    info: *Declaration_Info;
}

Identifier_Materialization :: struct {
    expression: *Identifier;
    declaration: *Declaration;
}

Retained_Expression_Frame :: struct {
    expression: *Expression;
    lookup_scope: string;
    finish: *Address_Map;
}

Body_Owner_Addition :: struct {
    owner: *Declaration;
    root: *Declaration;
    placed: bool;
}

// Only variables that reach the output select a data access mode. Procedures
// can use either handle; they never need an extra one of their own.
Windows_Data_Library :: struct {
    primary: *Windows_Storage;
    companion: string;
}

Generation_Draft :: struct {
    printed_names: Name_Map;
    private_names: Name_Map;
    private_serial: s64;
    windows_data: [] Windows_Data_Library;
    roots: [..] Macro_Root_Materialization;
    casts: [..] Type_Cast_Materialization;
    enum_backings: [..] Prefix_Enum_Backing_Materialization;
    fallback_macros: [..] Prefix_Enum_Fallback_Macro;
    identifiers: [..] Identifier_Materialization;
    roots_by_declaration: Address_Map;
    cast_names_by_expression: Address_Map;
    provisional_strings: [..] string;
    body_owner_additions: [..] Body_Owner_Addition;
    candidate_members: [..] *Declaration;
    committed: bool;
}

init_generation_draft :: (generation: *Generator_State, plan: *Generation_Draft) {
    plan.printed_names.allocator = generation.allocator;
    plan.roots.allocator = generation.allocator;
    plan.casts.allocator = generation.allocator;
    plan.enum_backings.allocator = generation.allocator;
    plan.fallback_macros.allocator = generation.allocator;
    plan.identifiers.allocator = generation.allocator;
    plan.roots_by_declaration.allocator = generation.allocator;
    plan.cast_names_by_expression.allocator = generation.allocator;
    plan.provisional_strings.allocator = generation.allocator;
    plan.body_owner_additions.allocator = generation.allocator;
    plan.candidate_members.allocator = generation.allocator;
}

copy_provisional_graph_string :: (
    generation: *Generator_State,
    plan: *Generation_Draft,
    value: string,
) -> string {
    if !generation.success return "";
    if value.count < 0 || (value.count > 0 && !value.data) {
        report_error(generation, "Bindings_Generator: provisional graph text has an invalid string view.");
        return "";
    }
    result := copy_string(value, generation.allocator);
    if value.count > 0 && !result.data {
        report_error(generation, "Bindings_Generator: could not allocate provisional graph text.");
        return "";
    }
    if result.data array_add(*plan.provisional_strings, result);
    return result;
}

dispose_generation_draft :: (
    generation: *Generator_State,
    plan: *Generation_Draft,
) {
    if !plan.committed {
        for plan.roots free(it.literal, generation.allocator);
        for plan.body_owner_additions free(it.owner, generation.allocator);
        for plan.provisional_strings free(it.data, generation.allocator);
    }
    dispose_name_map(*plan.printed_names);
    dispose_name_map(*plan.private_names);
    if plan.windows_data.data free(plan.windows_data.data, generation.allocator);
    dispose_address_map(*plan.roots_by_declaration);
    dispose_address_map(*plan.cast_names_by_expression);
    array_free(plan.roots);
    array_free(plan.casts);
    array_free(plan.enum_backings);
    array_free(plan.fallback_macros);
    array_free(plan.identifiers);
    array_free(plan.provisional_strings);
    array_free(plan.body_owner_additions);
    array_free(plan.candidate_members);
}

prepare_terminal_record_expression :: (
    generation: *Generator_State,
    records: *Prepared_C_Record_Builder,
    root: *Expression,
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
            report_error(generation, "Bindings_Generator: could not track terminal record expression roots.");
            return false;
        }
        if expression.kind == .STRUCT_LITERAL {
            literal := cast(*Struct_Literal) expression;
            if !prepare_c_value_type_dependencies(
                records, literal.struct_type,
            ) return false;
        }
        child_count := expression_child_count(expression);
        for child_index: 0..child_count - 1 {
            child := expression_child_at(expression, child_index);
            if !child {
                report_error(generation, "Bindings_Generator: a terminal expression has a missing child.");
                return false;
            }
            array_add(*pending, child);
        }
    }
    return generation.success;
}

prepare_terminal_record_declaration :: (
    generation: *Generator_State,
    records: *Prepared_C_Record_Builder,
    plan: *Generation_Draft,
    declaration: *Declaration,
    seen: *Address_Map,
) -> bool {
    if !generation.success || !declaration return false;
    if declaration.decl_flags & .OMIT_FROM_OUTPUT
        || (declaration.kind == .DECLARATION
            && generation.generator.options.omit_global_declarations
            && declaration.foreign_name)
        || map_contains(seen, declaration)
    {
        return true;
    }
    if !map_set(seen, declaration, declaration) {
        report_error(generation, "Bindings_Generator: could not track terminal declaration roots.");
        return false;
    }
    info := info_of(generation, declaration);
    if declaration.kind == .FUNCTION {
        if info && info.prepared_function_emission {
            snapshot := info.prepared_function_emission;
            for use_index: 0..snapshot.function_uses.count - 1 {
                use := snapshot.function_uses[use_index];
                if use.mode == .INNER_WRAPPER_CALL continue;
                arguments := function_emission_arguments(
                    generation,
                    Function_Emission_Use_Index.{
                        owner = snapshot, value = use_index,
                    },
                );
                if !generation.success return false;
                signature := use.function_type_form.data.function;
                if signature.return_type.source_identity
                    && !prepare_c_value_type_dependencies(
                        records, signature.return_type.source_identity,
                    )
                {
                    return false;
                }
                for argument: arguments {
                    if argument.declaration && argument.declaration.type
                        && !prepare_c_value_type_dependencies(
                            records, argument.declaration.type,
                        )
                    {
                        return false;
                    }
                    if use.mode == .FOREIGN_DECLARATION
                        && argument.expression
                        && !prepare_terminal_record_expression(
                            generation, records, argument.expression,
                        )
                    {
                        return false;
                    }
                }
            }
            for target: snapshot.type_owners if target.type_form
                && target.type_form.source_identity
                && !prepare_c_value_type_dependencies(
                    records, target.type_form.source_identity,
                )
            {
                return false;
            }
            for external: snapshot.external_definitions
                if external.type_form && external.type_form.source_identity
                    && !prepare_c_value_type_dependencies(
                        records, external.type_form.source_identity,
                    )
                {
                    return false;
                }
        }
        return generation.success;
    }

    if declaration.kind != .MACRO_DEFINITION && declaration.type
        && !prepare_c_value_type_dependencies(records, declaration.type)
    {
        return false;
    }
    if declaration.kind == .STRUCT {
        if !prepare_c_record(records, cast(*Struct) declaration) return false;
        for (cast(*Struct) declaration).declarations
            if !prepare_terminal_record_declaration(
                generation, records, plan, it, seen,
            ) return false;
    } else if declaration.kind == .ENUM {
        for (cast(*Enum) declaration).enumerates
            if !prepare_terminal_record_declaration(
                generation, records, plan, it, seen,
            ) return false;
    } else if declaration.kind == .NAMESPACE {
        for (cast(*Namespace) declaration).declarations
            if !prepare_terminal_record_declaration(
                generation, records, plan, it, seen,
            ) return false;
    } else if declaration.kind == .MACRO_DEFINITION
        && is_printed(generation, declaration, plan)
    {
        expression := prepared_declaration_expression(plan, declaration);
        if expression && !prepare_terminal_record_expression(
            generation, records, expression,
        ) return false;
    }
    if info {
        target := info.type_cast_targets;
        while target {
            if target.type && !prepare_c_value_type_dependencies(
                records, target.type,
            ) return false;
            target = target.next;
        }
    }
    return generation.success;
}

prepare_terminal_record_layouts :: (
    generation: *Generator_State,
    records: *Prepared_C_Record_Builder,
    plan: *Generation_Draft,
) -> bool {
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    for generation.generator.global_scope.members
        if !prepare_terminal_record_declaration(
            generation, records, plan, it, *seen,
        ) return false;
    return generation.success;
}

prepare_private_names :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    occupied: *Name_Map,
) -> bool {
    occupied.allocator = generation.allocator;
    for generation.generator.libraries
        if !reserve_output_name(generation, occupied, it.identifier) return false;
    for bindings.rows {
        if !reserve_output_name(generation, occupied, it.declaration.name)
            || !reserve_output_name(generation, occupied, it.declaration.output_name)
            || (it.source_declaration != it.declaration
                && (!reserve_output_name(generation, occupied, it.source_declaration.name)
                    || !reserve_output_name(generation, occupied, it.source_declaration.output_name)))
        {
            return false;
        }
    }
    for generation.parse.source_types.rows
        if !reserve_output_name(generation, occupied, it.name) return false;
    for generation.parse.source_types.values
        if !reserve_output_name(generation, occupied, it.name) return false;
    for generation.parse.source_types.enum_values
        if !reserve_output_name(generation, occupied, it.name) return false;
    for generation.parse.macros
        if !reserve_output_name(generation, occupied, it.name) return false;
    for generation.parse.effective_macros
        if !reserve_output_name(generation, occupied, it.name) return false;
    return generation.success;
}

// Allocate the collision set on the first synthetic name only. Include
// later declarations and visitor edits, not just names already printed.
private_output_name :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    plan: *Generation_Draft,
    purpose: string,
) -> string {
    names := *plan.private_names;
    if !names.count && !prepare_private_names(generation, bindings, names) return "";
    while generation.success {
        name := format_operation_string(generation, "__bindings_generator_%_%", purpose, plan.private_serial);
        if !generation.success return "";
        if !map_contains(names, name) {
            if !reserve_output_name(generation, names, name) return "";
            return name;
        }
        if plan.private_serial == S64_MAX {
            report_error(generation, "Bindings_Generator: exhausted private names for %.", purpose);
            return "";
        }
        plan.private_serial += 1;
    }
    return "";
}

existing_record_body_owner :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    plan: *Prepared_C_Record,
    macro_plan: *Generation_Draft,
) -> *Declaration {
    if !plan || !plan.record return null;
    record := cast(*Declaration) plan.record;
    if !(record.decl_flags & .IS_ANONYMOUS) && record.output_name
        && is_printed(generation, record, macro_plan)
    {
        return record;
    }
    for bindings.rows {
        row := it;
        declaration := row.declaration;
        if row.blocked || !declaration || declaration.kind != .TYPEDEF
            || !declaration.output_name || !is_printed(generation, declaration, macro_plan)
        {
            continue;
        }
        typedef := cast(*Typedef) declaration;
        if typedef.flags != 0 continue;
        underlying := find_underlying_type(typedef.type);
        if underlying && underlying.type_of_struct == plan.record
            return declaration;
    }
    return null;
}

stage_record_body_owners :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    plan: *Generation_Draft,
) -> bool {
    // The record builder visits an enclosing record before its by-value
    // children, so reverse order gives standalone child owners first.
    index := records.records_in_order.count;
    while index > 0 {
        index -= 1;
        record_plan := records.records_in_order[index];
        if !record_plan || !record_plan.layout_valid
            || !record_plan.requires_body_owner
        {
            continue;
        }
        owner := existing_record_body_owner(
            generation, bindings, record_plan, plan,
        );
        if !owner {
            owner_name := private_output_name(generation, bindings, plan, "body_owner");
            if !generation.success return false;
            // An anonymous body without a printable owner gets one
            // deterministic module-private typedef; collisions include source
            // and visitor-visible names, not just emitted declarations.
            owner_name = copy_provisional_graph_string(
                generation, plan, owner_name,
            );
            if !generation.success || !owner_name return false;
            generated_owner := New(Typedef, allocator = generation.allocator);
            if !generated_owner {
                report_error(generation, "Bindings_Generator: could not allocate an anonymous record body owner.");
                return false;
            }
            generated_owner.kind = .TYPEDEF;
            generated_owner.name = owner_name;
            generated_owner.output_name = owner_name;
            generated_owner.type = record_plan.record.type;
            owner = cast(*Declaration) generated_owner;
            array_add(*plan.body_owner_additions, .{owner = owner});
        }

        record_plan.body_owner = owner;
        record_plan.body_owner_name = copy_operation_string(
            generation, owner.output_name,
        );
        if !generation.success || !record_plan.body_owner_name return false;
    }

    if plan.body_owner_additions.count {
        member_count := generation.generator.global_scope.members.count;
        if member_count > S64_MAX - plan.body_owner_additions.count {
            report_error(generation, "Bindings_Generator: candidate declaration count overflowed.");
            return false;
        }
        candidate_count := member_count + plan.body_owner_additions.count;
        storage := NewArray(
            candidate_count, *Declaration, allocator = generation.allocator,
        );
        if candidate_count && !storage.data {
            report_error(generation, "Bindings_Generator: could not allocate candidate global declarations.");
            return false;
        }
        plan.candidate_members = .{
            data = storage.data,
            count = candidate_count,
            allocated = candidate_count,
            allocator = generation.allocator,
        };
        // The allocator can replace the member array or edit graph edges.
        // Borrow the members and resolve roots only after the last allocation.
        members := generation.generator.global_scope.members;
        if members.count != member_count {
            report_error(generation, "Bindings_Generator: global declaration count changed during body owner placement.");
            return false;
        }
        for * plan.body_owner_additions {
            type := it.owner.type;
            if !type || !type.type_of_struct {
                report_error(generation, "Bindings_Generator: a staged body owner has no record.");
                return false;
            }
            root := cast(*Declaration) type.type_of_struct;
            // Follow two links per step to detect cycles without a visited set.
            slow := root;
            while root.parent {
                root = root.parent;
                if !root.parent break;
                root = root.parent;
                slow = slow.parent;
                if root == slow {
                    report_error(generation, "Bindings_Generator: a staged body owner has a cyclic parent chain.");
                    return false;
                }
            }
            it.root = root;
        }
        output_index: s64;
        // Matching here proves global membership. Place each owner only once:
        // a repeated root could overrun storage or mask a missing root.
        for root_member: members {
            for * plan.body_owner_additions {
                if it.root != root_member continue;
                if it.placed {
                    report_error(generation, "Bindings_Generator: a staged body owner's global declaration root occurs twice.");
                    return false;
                }
                it.placed = true;
                plan.candidate_members[output_index] = it.owner;
                output_index += 1;
            }
            plan.candidate_members[output_index] = root_member;
            output_index += 1;
        }
        if output_index != candidate_count {
            report_error(generation, "Bindings_Generator: a staged body owner has no global declaration root.");
            return false;
        }
    }
    return generation.success;
}

publish_generation_draft :: (
    generation: *Generator_State,
    plan: *Generation_Draft,
) {
    // This is the final graph edit. No binding visitor or source evaluation
    // follows it, so the public literals need owned text but no private
    // projection snapshots or callback text index entries.
    for plan.roots it.declaration.expression = cast(*Expression) it.literal;
    for materialization: plan.enum_backings {
        enum_type := materialization.enum_type;
        if materialization.omit_enum {
            enum_type.decl_flags |= .OMIT_FROM_OUTPUT;
            for index: materialization.fallback_start..materialization.fallback_start + materialization.fallback_count - 1 {
                fallback := plan.fallback_macros[index];
                fallback.declaration.decl_flags &= ~Declaration_Flags.OMIT_FROM_OUTPUT;
                fallback.info.enum_projection_member = null;
                fallback.info.macro_publication = .PUBLISHED_VALUE;
            }
            continue;
        }
        enum_type.type = materialization.backing;
        if materialization.is_unsigned enum_type.flags |= .IS_UNSIGNED;
        else enum_type.flags &= ~Enum.Enum_Flags.IS_UNSIGNED;
        for member: enum_type.enumerates member.type = materialization.backing;
    }

    for plan.identifiers it.expression.declaration = it.declaration;
    if plan.candidate_members.allocated {
        generator := generation.generator;
        old_members := generator.global_scope.members;
        generator.global_scope.members = plan.candidate_members;
        plan.candidate_members = .{allocator = generation.allocator};
        array_free(old_members);
    }
    plan.committed = true;
}

prepared_declaration_expression :: (
    plan: *Generation_Draft,
    declaration: *Declaration,
) -> *Expression {
    staged := prepared_declaration_root(plan, declaration);
    if staged return cast(*Expression) staged.literal;
    return declaration.expression;
}

prepared_declaration_root :: (
    plan: *Generation_Draft,
    declaration: *Declaration,
) -> *Macro_Root_Materialization {
    staged, found := map_find(*plan.roots_by_declaration, declaration);
    return ifx found then cast(*Macro_Root_Materialization) staged else null;
}

prepared_prefix_enum_backing :: (
    plan: *Generation_Draft,
    enum_type: *Enum,
) -> *CType {
    for plan.enum_backings if it.enum_type == enum_type return it.backing;
    return enum_type.type;
}

prepared_prefix_enum_is_unsigned :: (
    plan: *Generation_Draft,
    enum_type: *Enum,
) -> bool {
    for plan.enum_backings if it.enum_type == enum_type return it.is_unsigned;
    return (enum_type.flags & .IS_UNSIGNED) != 0;
}

prepared_prefix_enum_is_omitted :: (
    plan: *Generation_Draft,
    enum_type: *Enum,
) -> bool {
    for plan.enum_backings if it.enum_type == enum_type return it.omit_enum;
    return (enum_type.decl_flags & .OMIT_FROM_OUTPUT) != 0;
}

prepared_prefix_macro_is_fallback :: (
    plan: *Generation_Draft,
    macro: *Declaration,
) -> bool {
    for plan.fallback_macros if it.declaration == macro return true;
    return false;
}

macro_is_enum_projection :: (generation: *Generator_State, macro: *Declaration) -> bool {
    info := info_of(generation, macro);
    member := ifx info then info.enum_projection_member else null;
    if !macro.expression || !member || macro.expression.kind != .LITERAL return false;
    literal := cast(*Literal) macro.expression;
    owner := enum_member_owner(member);
    return literal.literal_kind == .ENUM && !literal.raw_value
        && literal.enum_value == member && literal.enum_type == owner
        && member.name == macro.name && owner != null;
}

source_demand_projection_is_current :: (
    generation: *Generator_State,
    macro: *Declaration,
    info: *Declaration_Info,
) -> bool {
    return info.has_source_input && info.source_demand
        && source_projection_matches(generation, info, macro.expression);
}

prepare_source_macro_publication :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    macro: *Declaration,
    info: *Declaration_Info,
) -> bool {
    if !info.has_source_input
        || !source_projection_matches(generation, info, macro.expression)
        || macro_is_enum_projection(generation, macro)
    {
        return generation.success;
    }
    if macro.expression && macro.expression.kind == .STRUCT_LITERAL {
        tokens: [..] Macro_Token;
        tokens.allocator = generation.allocator;
        defer array_free(tokens);
        _, expanded := expand_c_object_macro(generation, macro, *tokens, bindings, compound_type_forwarding = true);
        expression: *Expression;
        reason := expanded.reason;
        if expanded.status == .VALUE
            expression, reason = source_compound_macro(generation, bindings, info, tokens, expanded.source_signature);
        if !generation.success return false;
        if !expression {
            info.macro_publication = .REJECTED;
            report_unsupported(generation, "Skipping macro %: %.", macro.name,
                ifx reason then reason else "current source does not yield a positional C compound literal");
        } else if expression != macro.expression {
            if !record_source_projection(generation, info, expression) return false;
            macro.expression = expression;
        }
        // The common graph walk validates the type owner and expression children.
        return true;
    }
    // Named projections use the publication graph. A scalar preview must
    // replay its demand even if the spelling or expansion was an identifier.
    if !macro.expression || macro.expression.kind != .LITERAL return generation.success;
    value := evaluate_c_macro_integer(generation, macro, bindings);
    if !generation.success return false;
    if value.status != .VALUE {
        info.macro_publication = .REJECTED;
        report_unsupported(generation, "Skipping macro %: %.", macro.name, value.reason);
        return generation.success;
    }
    raw: string;
    if value.is_float {
        raw = c_float_jai_expression(
            generation, value.float_width, value.float_bits, value.float_type_owner, bindings,
        );
    } else if value.is_string {
        raw = c_jai_string_literal_expression(generation, value.string_value);
    } else if value.is_pointer {
        raw = c_pointer_jai_expression(generation, value, bindings);
    } else {
        raw = c_integer_jai_expression(generation, value.value, bindings);
    }
    if !generation.success return false;
    if !raw {
        info.macro_publication = .REJECTED;
        report_unsupported(generation, "Skipping macro %: its current C value has no ordinary Jai representation.", macro.name);
        return generation.success;
    }
    info.macro_publication = .PUBLISHED_VALUE;
    return true;
}

stage_macro_scalar_literal :: (
    generation: *Generator_State,
    declaration: *Declaration,
    literal_kind: Literal_Kind,
    raw_value: string,
    plan: *Generation_Draft,
    has_enum_constant := false,
    enum_constant: C_Integer_Value = .{},
) -> bool {
    if !generation.success return false;
    literal := new_graph_object(generation, Literal);
    if !literal return false;
    owned := copy_provisional_graph_string(generation, plan, raw_value);
    if !generation.success {
        free(literal, generation.allocator);
        return false;
    }
    literal.kind = .LITERAL;
    literal.literal_kind = literal_kind;
    literal.raw_value = owned;
    array_add(*plan.roots, .{
        declaration = declaration,
        literal = literal,
        has_enum_constant = has_enum_constant,
        enum_constant = enum_constant,
    });
    return true;
}

prefix_enum_type_referenced :: (
    generation: *Generator_State,
    root: *CType,
    enum_type: *Enum,
) -> bool {
    pending: [..] *CType;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    if root array_add(*pending, root);
    while pending.count {
        type := pending[pending.count - 1];
        pending.count -= 1;
        if !type || map_contains(*seen, type) continue;
        if !map_set(*seen, type, type) {
            report_error(generation, "Bindings_Generator: could not track prefix enum type uses.");
            return true;
        }
        if type.type_of_enum == enum_type return true;
        if type.pointer_to array_add(*pending, type.pointer_to);
        if type.array_element_type array_add(*pending, type.array_element_type);
        if type.type_of_typedef && type.type_of_typedef.type
            array_add(*pending, type.type_of_typedef.type);
        if type.type_of_function {
            function_type := type.type_of_function;
            if function_type.return_type array_add(*pending, function_type.return_type);
            for function_type.arguments if it.type array_add(*pending, it.type);
        }
        for type.template_instantiation_params array_add(*pending, it);
    }
    return false;
}

prefix_enum_expression_referenced :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    root: *Expression,
    enum_type: *Enum,
) -> bool {
    pending: [..] *Expression;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    if root array_add(*pending, root);
    while pending.count {
        expression := pending[pending.count - 1];
        pending.count -= 1;
        if !expression || map_contains(*seen, expression) continue;
        if !map_set(*seen, expression, expression) {
            report_error(generation, "Bindings_Generator: could not track prefix enum expression uses.");
            return true;
        }
        if expression.kind == .LITERAL {
            literal := cast(*Literal) expression;
            if !literal.raw_value && literal.literal_kind == .ENUM
                && literal.enum_type == enum_type
            {
                return true;
            }
        } else if expression.kind == .IDENTIFIER {
            selected := current_bindings_select_identifier(
                bindings, cast(*Identifier) expression,
            );
            if selected.status == .FOUND {
                if selected.declaration == cast(*Declaration) enum_type
                    || enum_member_owner(selected.declaration) == enum_type
                {
                    return true;
                }
                if selected.declaration.kind == .MACRO_DEFINITION {
                    info := info_of(generation, selected.declaration);
                    if info && info.enum_projection_member
                        && enum_member_owner(info.enum_projection_member) == enum_type
                    {
                        return true;
                    }
                }
            }
        } else if expression.kind == .STRUCT_LITERAL {
            struct_type := (cast(*Struct_Literal) expression).struct_type;
            if struct_type && struct_type.type_of_enum == enum_type return true;
        } else if expression.kind == .TYPE_CAST {
            for generation.info.keys {
                if !it continue;
                info := cast(*Declaration_Info) generation.info.values[it_index];
                target := info.type_cast_targets;
                while target {
                    if target.expression == expression
                        && (target.declaration == cast(*Declaration) enum_type
                            || (target.type && target.type.type_of_enum == enum_type))
                    {
                        return true;
                    }
                    target = target.next;
                }
            }
        }
        child_count := expression_child_count(expression);
        for child_index: 0..child_count - 1 {
            child := expression_child_at(expression, child_index);
            if !child {
                report_error(generation, "Bindings_Generator: prefix enum use has a missing expression child.");
                return true;
            }
            array_add(*pending, child);
        }
    }
    return false;
}

prefix_enum_has_captured_use :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    enum_type: *Enum,
) -> bool {
    for generation.info.keys {
        if !it continue;
        declaration := cast(*Declaration) it;
        info := cast(*Declaration_Info) generation.info.values[it_index];
        own_projection := declaration.kind == .MACRO_DEFINITION
            && info.enum_projection_member
            && info.enum_projection_member.parent == cast(*Declaration) enum_type;
        if declaration.type && prefix_enum_type_referenced(generation, declaration.type, enum_type)
            || (!own_projection && declaration.parent != cast(*Declaration) enum_type
                && prefix_enum_expression_referenced(
                    generation, bindings, declaration.expression, enum_type,
                ))
        {
            return true;
        }
        snapshot := info.prepared_function_emission;
        if !snapshot continue;
        for external: snapshot.external_definitions
            if external.declaration == cast(*Declaration) enum_type
                || external.parent == cast(*Declaration) enum_type
            {
                return true;
            } else if external.declaration && external.declaration.kind == .MACRO_DEFINITION {
                external_info := info_of(generation, external.declaration);
                if external_info && external_info.enum_projection_member
                    && enum_member_owner(external_info.enum_projection_member) == enum_type
                {
                    return true;
                }
            }
        for owner: snapshot.type_owners
            if owner.declaration == cast(*Declaration) enum_type
                || owner.parent == cast(*Declaration) enum_type
            {
                return true;
            }
        for use: snapshot.function_uses {
            if emitted_c_type_product_mentions_enum(
                generation, use.function_type_form, enum_type,
            ) return true;
        }
        for external: snapshot.external_definitions
            if emitted_c_type_product_mentions_enum(
                generation, external.type_form, enum_type,
            ) return true;
        for owner: snapshot.type_owners
            if emitted_c_type_product_mentions_enum(
                generation, owner.type_form, enum_type,
            ) return true;
        if !generation.success return false;
    }
    return false;
}

materialize_c_macro_values :: (
    generation: *Generator_State,
    bindings: *Current_Bindings,
    plan: *Generation_Draft,
) -> bool {
    if !generation.success return false;
    for macro: generation.parse.macros {
        info := info_of(generation, macro);
        if !info || !info.source_demand continue;
        if info.macro_publication != .PUBLISHED_VALUE continue;
        if macro_is_enum_projection(generation, macro) continue;
        if !source_demand_projection_is_current(generation, macro, info) continue;
        if !macro.expression || macro.expression.kind != .LITERAL continue;

        evaluated := evaluate_c_macro_integer(generation, macro, bindings);
        if !generation.success return false;
        if evaluated.status == .VALUE {
            raw: string;
            literal_kind := Literal_Kind.INTEGER;
            if evaluated.is_float {
                literal_kind = .FLOATING_POINT;
                raw = c_float_jai_expression(generation, evaluated.float_width, evaluated.float_bits,
                    evaluated.float_type_owner, bindings);
            } else if evaluated.is_string {
                literal_kind = .STRING;
                raw = c_jai_string_literal_expression(generation, evaluated.string_value);
            } else if evaluated.is_pointer {
                raw = c_pointer_jai_expression(generation, evaluated, bindings);
            } else {
                if evaluated.value.type.rank == .BOOL literal_kind = .BOOL;
                original_character := info.source_preview
                    && info.source_preview.kind == .LITERAL
                    && info.source_preview_kind == .CHARACTER;
                if original_character && source_demand_projection_is_current(generation, macro, info) {
                    literal_kind = .CHARACTER;
                    raw = c_typed_character_jai_expression(generation, evaluated.value);
                } else {
                    raw = c_integer_jai_expression(generation, evaluated.value, bindings);
                }
            }
            if !generation.success || !raw
                || !stage_macro_scalar_literal(generation, macro, literal_kind, raw, plan)
            {
                if generation.success report_error(generation, "Bindings_Generator: C scalar macro % has no printable Jai Literal.", macro.name);
                return false;
            }
            continue;
        }
        report_error(generation, "Bindings_Generator: required C integer macro % could not be materialized: %.", macro.name, evaluated.reason);
        return false;
    }

    for generation.info.keys {
        if !it continue;
        declaration := cast(*Declaration) it;
        info := cast(*Declaration_Info) generation.info.values[it_index];
        if !info.has_source_input || is_null_cursor(info.source_initializer_cursor) continue;
        // An enumerator removed by a visitor no longer contributes a default.
        if declaration.parent && declaration.parent.kind == .ENUM
            && current_bindings_lookup_owner(bindings, declaration).status == .ABSENT continue;
        if !source_demand_projection_is_current(generation, declaration, info) continue;
        evaluated := evaluate_c_source_initializer(generation, declaration, bindings);
        if !generation.success return false;
        if evaluated.status != .VALUE {
            report_error(
                generation,
                "Bindings_Generator: retained source initializer % no longer has a representable value: %.",
                declaration.name,
                evaluated.reason,
            );
            return false;
        }
        evaluated = c_convert_source_initializer(
            generation, bindings, declaration, info.source_initializer_cursor, evaluated,
            info.source_context,
        );
        if !generation.success return false;
        if evaluated.status != .VALUE {
            report_error(
                generation,
                "Bindings_Generator: retained source initializer % no longer fits its declared type: %.",
                declaration.name,
                evaluated.reason,
            );
            return false;
        }
        literal_kind := Literal_Kind.INTEGER;
        raw: string;
        is_enum_member := declaration.parent && declaration.parent.kind == .ENUM;
        if evaluated.is_float {
            literal_kind = .FLOATING_POINT;
            raw = c_float_jai_expression(
                generation,
                evaluated.float_width,
                evaluated.float_bits,
                evaluated.float_type_owner,
                bindings,
            );
        } else if evaluated.is_string {
            literal_kind = .STRING;
            raw = c_jai_string_literal_expression(generation, evaluated.string_value);
        } else if evaluated.is_pointer {
            raw = c_pointer_jai_expression(generation, evaluated, bindings);
        } else {
            if evaluated.value.type.rank == .BOOL literal_kind = .BOOL;
            else if info.source_preview_kind == .CHARACTER && !is_enum_member {
                literal_kind = .CHARACTER;
                raw = c_typed_character_jai_expression(generation, evaluated.value);
            }
            if !raw {
                integer := evaluated.value;
                if is_enum_member {
                    integer.type.enum_owner = null;
                    integer.type.enum_scoped = false;
                    integer.type.enum_fixed = false;
                    integer.type.has_enum_promotion = false;
                    integer.type.type_owner = null;
                }
                raw = c_integer_jai_expression(generation, integer, bindings);
            }
        }
        if !generation.success || !raw
            || !stage_macro_scalar_literal(
                generation,
                declaration,
                literal_kind,
                raw,
                plan,
                has_enum_constant = is_enum_member,
                enum_constant = evaluated.value,
            )
        {
            if generation.success
                report_error(generation, "Bindings_Generator: retained source initializer % has no printable Literal.", declaration.name);
            return false;
        }
    }

    for top_level: generation.generator.global_scope.members {
        if top_level.kind != .ENUM continue;
        enum_type := cast(*Enum) top_level;
        values: [..] Prefix_Enum_Prepared_Value;
        values.allocator = generation.allocator;
        defer array_free(values);
        has_negative := false;
        has_unsigned_high := false;
        requires_fallback := false;
        for member: enum_type.enumerates {
            info := info_of(generation, member);
            if !info || !info.source_macro_owner continue;
            macro := info.source_macro_owner;
            macro_info := info_of(generation, macro);
            if !macro_info || !macro_info.has_source_input {
                report_error(generation, "Bindings_Generator: grouped enum member % lost its source macro input.", member.name);
                return false;
            }
            value: C_Integer_Result;
            if !source_projection_matches(generation, info, member.expression) {
                expected := ifx info.enum_source_type.width then *info.enum_source_type else null;
                value = prepare_authored_scalar_value(generation, member, bindings, expected);
            } else {
                value = evaluate_c_macro_integer(generation, macro, bindings);
            }
            if !generation.success return false;
            if value.status != .VALUE {
                report_error(
                    generation,
                    "Bindings_Generator: grouped enum member % has no current integer value: %.",
                    member.name,
                    value.reason,
                );
                return false;
            }
            if value.is_float || value.is_pointer || value.is_string {
                requires_fallback = true;
            } else {
                if value.value.type.is_signed {
                    if c_integer_signed_value(value.value) < 0 has_negative = true;
                } else if value.value.bits > cast(u64) S64_MAX {
                    has_unsigned_high = true;
                }
            }
            array_add(*values, .{macro, value, member});
        }
        if !values.count continue;
        if requires_fallback || (has_negative && has_unsigned_high) {
            group_is_used := prefix_enum_has_captured_use(generation, bindings, enum_type);
            if !generation.success return false;
            if group_is_used {
                report_error(
                    generation,
                    "Bindings_Generator: edited prefix enum % has values outside one admissible integer backing used by captured output.",
                    enum_type.name,
                );
                return false;
            }
            fallback_start := plan.fallback_macros.count;
            for value: values {
                macro_info := info_of(generation, value.macro);
                if !macro_info {
                    report_error(generation, "Bindings_Generator: fallback macro % lost its source receipt.", value.macro.name);
                    return false;
                }
                raw := c_source_value_jai_expression(
                    generation, value.value, macro_info.source_demand, bindings,
                );
                literal_kind := ifx value.value.is_float then Literal_Kind.FLOATING_POINT
                    else ifx value.value.is_string then Literal_Kind.STRING
                    else ifx value.value.value.type.rank == .BOOL then Literal_Kind.BOOL
                    else ifx macro_info.source_demand
                        && macro_info.source_demand.root_is_character
                        then Literal_Kind.CHARACTER
                        else Literal_Kind.INTEGER;
                if !generation.success || !raw
                    || !stage_macro_scalar_literal(
                        generation, value.macro, literal_kind, raw, plan,
                    )
                {
                    if generation.success
                        report_error(generation, "Bindings_Generator: could not stage fallback macro %.", value.macro.name);
                    return false;
                }
                array_add(*plan.fallback_macros, .{value.macro, macro_info});
            }
            array_add(*plan.enum_backings, .{
                enum_type = enum_type,
                backing = enum_type.type,
                is_unsigned = (enum_type.flags & .IS_UNSIGNED) != 0,
                omit_enum = true,
                fallback_start = fallback_start,
                fallback_count = plan.fallback_macros.count - fallback_start,
            });
            continue;
        }
        use_unsigned := has_unsigned_high;
        backing := ifx use_unsigned
            then generation.generator.type_def_u64 else generation.generator.type_def_s64;
        if !backing {
            report_error(generation, "Bindings_Generator: no Jai integer type is available for a generated prefix enum.");
            return false;
        }
        array_add(*plan.enum_backings, .{
            enum_type = enum_type,
            backing = backing,
            is_unsigned = use_unsigned,
        });
        for values {
            member := it.member;
            // collect_macro_enums owns the source type and original constant.
            // Keep the new value private until the draft is published.
            payload := c_enum_payload_text(generation, it.value.value);
            if !generation.success || !payload
                || !stage_macro_scalar_literal(
                    generation,
                    member,
                    .INTEGER,
                    payload,
                    plan,
                    has_enum_constant = true,
                    enum_constant = it.value.value,
                )
            {
                if generation.success
                    report_error(generation, "Bindings_Generator: could not prepare grouped enum member %.", member.name);
                return false;
            }
        }
    }

    cast_targets: Address_Map;
    cast_targets.allocator = generation.allocator;
    defer dispose_address_map(*cast_targets);
    for generation.info.keys {
        if !it continue;
        info := cast(*Declaration_Info) generation.info.values[it_index];
            target := info.type_cast_targets;
            while target {
                existing := cast(*Type_Cast_Target) map_find(*cast_targets, target.expression);
                if existing {
                    existing_name := existing.rendered_name;
                    target_name := target.rendered_name;
                    if existing_name != target_name {
                        report_error(generation, "Bindings_Generator: one retained C cast has conflicting current type owners.");
                    return false;
                }
            } else if !map_set(*cast_targets, target.expression, target) {
                report_error(generation, "Bindings_Generator: could not index retained C cast targets.");
                return false;
            }
            target = target.next;
        }
    }

    pending_declarations: [..] *Declaration;
    pending_declarations.allocator = generation.allocator;
    defer array_free(pending_declarations);
    pending_expressions: [..] Retained_Expression_Frame;
    pending_expressions.allocator = generation.allocator;
    defer array_free(pending_expressions);
    pending_types: [..] *CType;
    pending_types.allocator = generation.allocator;
    defer array_free(pending_types);
    seen_declarations: Address_Map;
    seen_declarations.allocator = generation.allocator;
    defer dispose_address_map(*seen_declarations);
    seen_types: Address_Map;
    seen_types.allocator = generation.allocator;
    defer dispose_address_map(*seen_types);
    // A shared subtree can resolve casts differently in each lexical scope.
    // Within a scope, an expression is absent, active (non-null) or finished.
    scopes: Name_Map;
    scopes.allocator = generation.allocator;
    defer {
        for scopes.values if it {
            dispose_address_map(cast(*Address_Map) it);
            free(it, generation.allocator);
        }
        dispose_name_map(*scopes);
    }
    for generation.generator.global_scope.members array_add(*pending_declarations, it);
    while pending_declarations.count || pending_expressions.count || pending_types.count {
        while pending_declarations.count {
            declaration := pending_declarations[pending_declarations.count - 1];
            pending_declarations.count -= 1;
            if !declaration || map_contains(*seen_declarations, declaration) continue;
            if !map_set(*seen_declarations, declaration, declaration) {
                report_error(generation, "Bindings_Generator: could not track retained declarations.");
                return false;
            }
            if declaration.kind == .MACRO_DEFINITION {
                // A visitor can omit a macro after its source expression was
                // previewed. That expression does not reach the output graph.
                if declaration.decl_flags & .OMIT_FROM_OUTPUT continue;
                info := info_of(generation, declaration);
                if !info {
                    report_error(generation, "Bindings_Generator: retained macro has no operation metadata.");
                    return false;
                }
                if info.macro_publication != .PUBLISHED_VALUE
                    && info.macro_publication != .PUBLISHED_TYPE
                {
                    continue;
                }
            }
            declaration_info := info_of(generation, declaration);
            if declaration.kind == .FUNCTION
                && declaration_info && declaration_info.prepared_function_emission
            {
                snapshot := declaration_info.prepared_function_emission;
                for use, use_index: snapshot.function_uses {
                    if use.mode == .INNER_WRAPPER_CALL continue;
                    selected_arguments := function_emission_arguments(
                        generation,
                        Function_Emission_Use_Index.{
                            owner = snapshot, value = use_index,
                        },
                    );
                    if !generation.success return false;
                    for selected_arguments
                        if it.declaration && it.declaration.type
                    {
                        array_add(*pending_types, it.declaration.type);
                    }
                }
                for use, use_index: snapshot.function_uses {
                    if use.mode != .FOREIGN_DECLARATION continue;
                    selected_arguments := function_emission_arguments(
                        generation,
                        Function_Emission_Use_Index.{
                            owner = snapshot, value = use_index,
                        },
                    );
                    if !generation.success return false;
                    for argument: selected_arguments if argument.expression
                        array_add(*pending_expressions, .{
                            expression = argument.expression,
                            lookup_scope = argument.source_context.lookup_scope,
                        });
                }
            }
            if declaration.type array_add(*pending_types, declaration.type);
            if declaration.expression array_add(*pending_expressions, .{
                expression = declaration.expression,
                lookup_scope = ifx declaration_info then declaration_info.source_context.lookup_scope else "",
            });
            if declaration.kind == .STRUCT {
                for (cast(*Struct) declaration).declarations array_add(*pending_declarations, it);
            } else if declaration.kind == .ENUM {
                for (cast(*Enum) declaration).enumerates array_add(*pending_declarations, it);
            } else if declaration.kind == .NAMESPACE {
                for (cast(*Namespace) declaration).declarations array_add(*pending_declarations, it);
            } else if declaration.kind == .FUNCTION && declaration.type && declaration.type.type_of_function {
                for declaration.type.type_of_function.arguments array_add(*pending_declarations, it);
            }
        }
        if !pending_expressions.count {
            if !pending_types.count continue;
            type := pending_types[pending_types.count - 1];
            pending_types.count -= 1;
            if !type || map_contains(*seen_types, type) continue;
            if !map_set(*seen_types, type, type) {
                report_error(generation, "Bindings_Generator: could not track retained CType roots.");
                return false;
            }
            if type.pointer_to array_add(*pending_types, type.pointer_to);
            if type.array_element_type array_add(*pending_types, type.array_element_type);
            if type.type_of_typedef && type.type_of_typedef.type
                array_add(*pending_types, type.type_of_typedef.type);
            if type.type_of_struct array_add(*pending_declarations, cast(*Declaration) type.type_of_struct);
            if type.type_of_enum array_add(*pending_declarations, cast(*Declaration) type.type_of_enum);
            if type.type_of_function {
                function_type := type.type_of_function;
                if function_type.return_type array_add(*pending_types, function_type.return_type);
                for argument: function_type.arguments {
                    if argument.type array_add(*pending_types, argument.type);
                    array_add(*pending_declarations, argument);
                }
            }
            for type.template_instantiation_params array_add(*pending_types, it);
            continue;
        }
        frame := pending_expressions[pending_expressions.count - 1];
        pending_expressions.count -= 1;
        expression := frame.expression;
        if frame.finish {
            if !map_set(frame.finish, expression, null) {
                report_error(generation, "Bindings_Generator: could not complete retained expression traversal.");
                return false;
            }
            continue;
        }
        // Literal leaves have no children or identifier/cast fixups.
        if !expression || expression.kind == .LITERAL continue;
        seen := cast(*Address_Map) map_find(*scopes, frame.lookup_scope);
        if !seen {
            seen = New(Address_Map, allocator = generation.allocator);
            if !seen || !map_set(*scopes, frame.lookup_scope, seen) {
                if seen free(seen, generation.allocator);
                report_error(generation, "Bindings_Generator: could not track retained expression scopes.");
                return false;
            }
            seen.allocator = generation.allocator;
        }
        active, found := map_find(seen, expression);
        if active {
            report_error(generation, "Bindings_Generator: retained expression graph contains a cycle.");
            return false;
        }
        if found continue;
        if !map_set(seen, expression, expression) {
            report_error(generation, "Bindings_Generator: could not track retained expressions.");
            return false;
        }
        array_add(*pending_expressions, .{expression = expression, finish = seen});
        if expression.kind == .TYPE_CAST {
            type_cast := cast(*Type_Cast) expression;
            target := cast(*Type_Cast_Target) map_find(*cast_targets, expression);
            rendered: string;
            if target {
                rendered = target.rendered_name;
                if target.type array_add(*pending_types, target.type);
            }
            else {
                lookup := resolve_c_cast_target(
                    generation,
                    bindings,
                    type_cast.type_name,
                    frame.lookup_scope,
                );
                if lookup.status == .ALLOCATION_FAILED {
                    report_error(generation, lookup.cause);
                    return false;
                }
                if lookup.status != .FOUND || !lookup.rendered_name || !lookup.type {
                    if lookup.cause
                        report_error(generation, "Bindings_Generator: retained C cast target % has no admitted Jai owner (status %): %.", type_cast.type_name, lookup.status, lookup.cause);
                    else
                        report_error(generation, "Bindings_Generator: retained C cast target % has no printable Jai owner (status %).", type_cast.type_name, lookup.status);
                    return false;
                }
                rendered = lookup.rendered_name;
                array_add(*pending_types, lookup.type);
            }
            if rendered != type_cast.type_name {
                already_staged := false;
                for plan.casts if it.expression == type_cast {
                    if it.type_name != rendered {
                        report_error(generation, "Bindings_Generator: one retained cast has conflicting lexical type owners.");
                        return false;
                    }
                    already_staged = true;
                    break;
                }
                if !already_staged {
                    // Rendering needs the Jai spelling only for this draft. Keep
                    // the frozen C spelling on the graph so retained expressions
                    // resolve against the current owner, including later renames.
                    array_add(*plan.casts, .{type_cast, rendered});
                }
            }
            if !type_cast.operand {
                report_error(generation, "Bindings_Generator: retained cast has a missing operand.");
                return false;
            }
            array_add(*pending_expressions, .{expression = type_cast.operand, lookup_scope = frame.lookup_scope});
        } else if expression.kind == .IDENTIFIER {
            identifier := cast(*Identifier) expression;
            selected := current_bindings_select_identifier(bindings, identifier);
            if selected.status == .ALLOCATION_FAILED {
                report_error(generation, selected.cause);
                return false;
            }
            if selected.status != .FOUND {
                report_error(generation, "Bindings_Generator: retained identifier % has no unique current declaration owner.", identifier.name);
                return false;
            }
            if identifier.declaration != selected.declaration {
                existing_slot := false;
                for plan.identifiers if it.expression == identifier {
                    if it.declaration != selected.declaration {
                        report_error(generation, "Bindings_Generator: one retained Identifier has conflicting current owners.");
                        return false;
                    }
                    existing_slot = true;
                    break;
                }
                if !existing_slot
                    array_add(*plan.identifiers, .{identifier, selected.declaration});
            }
        } else if expression.kind == .PARENTHESES {
            child := (cast(*Parentheses) expression).inner;
            if !child {
                report_error(generation, "Bindings_Generator: retained parentheses has a missing child.");
                return false;
            }
            array_add(*pending_expressions, .{expression = child, lookup_scope = frame.lookup_scope});
        } else if expression.kind == .UNARY_OPERATOR {
            child := (cast(*Unary_Operator) expression).operand;
            if !child {
                report_error(generation, "Bindings_Generator: retained unary expression has a missing operand.");
                return false;
            }
            array_add(*pending_expressions, .{expression = child, lookup_scope = frame.lookup_scope});
        } else if expression.kind == .BINARY_OPERATOR {
            binary := cast(*Binary_Operator) expression;
            if !binary.left || !binary.right {
                report_error(generation, "Bindings_Generator: retained binary expression has a missing operand.");
                return false;
            }
            array_add(*pending_expressions, .{expression = binary.left, lookup_scope = frame.lookup_scope});
            array_add(*pending_expressions, .{expression = binary.right, lookup_scope = frame.lookup_scope});
        } else if expression.kind == .STRUCT_LITERAL {
            struct_literal := cast(*Struct_Literal) expression;
            type_result := emittable_struct_literal_type(
                bindings, generation, struct_literal.struct_type,
            );
            if type_result.status == .ALLOCATION_FAILED {
                report_error(generation, type_result.cause);
                return false;
            }
            if type_result.status != .FOUND {
                report_error(generation, "Bindings_Generator: retained compound literal has no unique current type owner.");
                return false;
            }
            if struct_literal.struct_type array_add(*pending_types, struct_literal.struct_type);
            for struct_literal.arguments {
                if !it {
                    report_error(generation, "Bindings_Generator: retained compound literal has a missing argument.");
                    return false;
                }
                array_add(*pending_expressions, .{expression = it, lookup_scope = frame.lookup_scope});
            }
        }
    }

    for * plan.roots {
        row := it;
        if !map_set(*plan.roots_by_declaration, row.declaration, row) {
            report_error(generation, "Bindings_Generator: could not index terminal expression roots.");
            return false;
        }
    }
    for * plan.casts {
        row := it;
        if !map_set(*plan.cast_names_by_expression, row.expression, *row.type_name) {
            report_error(generation, "Bindings_Generator: could not index terminal cast spellings.");
            return false;
        }
    }
    return generation.success;
}

blank_line_between :: (generation: *Generator_State, previous: *Declaration, next: *Declaration, flag: Mimic_Spacing_Flags) -> bool {
    if !previous return false;
    if !(generation.generator.options.mimic_spacing_flags & flag) return true;
    // A comment always opens a new paragraph.
    if next.comment.text && generation.generator.options.try_to_preserve_comments return true;
    a := info_of(generation, previous);
    b := info_of(generation, next);
    if !a || !b || !a.end_line || !b.start_line return true;
    if previous.location.file != next.location.file return true;
    return b.start_line > a.end_line + 1;
}

print_comment :: (generation: *Generator_State, builder: *String_Builder, comment: Comment, indent: string) {
    if !comment.text || !generation.generator.options.try_to_preserve_comments return;
    if !indent {
        append(builder, comment.text);
        append(builder, "\n");
        return;
    }
    text := comment.text;
    while true {
        line, more := comment_line(*text);
        append(builder, indent);
        append(builder, line);
        append(builder, "\n");
        if !more break;
    }
}

append_padding :: (builder: *String_Builder, count: s64) {
    for 1..count append(builder, " ");
}

// A visitor can edit the underlying graph without replacing its root. Only
// publish a consumer check against a signature still proven by the header.
print_external_callback_check :: (
    generation: *Generator_State, builder: *String_Builder, owner: *Declaration,
    info: *Declaration_Info, bindings: *Current_Bindings, records: *Prepared_C_Record_Builder,
    plan: *Generation_Draft,
) -> bool {
    types: Emitted_C_Type_Builder;
    if !initialize_emitted_c_type_builder(*types, generation, *records.by_record) return false;
    defer dispose_emitted_c_type_builder(*types);
    form := emitted_c_type_from_graph(*types, owner.type);
    if !generation.success return false;
    source := clang_getTypedefDeclUnderlyingType(clang_getTypeDeclaration(info.source_type));
    name := owner.output_name;
    if !cx_type_form_matches_emitted(generation, source, form) {
        report_error(generation, "Bindings_Generator: external callback % lost its original C signature.", name);
        return false;
    }
    if !require_emitted_c_type(generation, bindings, records, form, .CALLABLE, owner) return false;
    print_to_builder(builder, "#assert #exists(%), \"Supply omitted C callback %.\";\n", name, name);
    print_to_builder(builder, "#assert % == (", name);
    if !print_emitted_c_type_syntax(
        generation, builder, form, .CALLABLE, bindings, records, owner, plan, "", false,
    ) return false;
    print_to_builder(builder, "), \"Expected the original #c_call signature of %.\";\n", name);
    return generation.success && !builder.failed;
}

// Even without generator callbacks a custom allocator can edit a saved
// declaration during validation or draft preparation. Check before either
// starts: a hook can also replace itself.
draft_can_call_user_code :: (generation: *Generator_State) -> bool {
    if MEMORY_DEBUGGER_ENABLED || context.print_style.struct_printer
        || generation.allocator.proc != default_allocator_proc || generation.allocator.data
        || context.allocator.proc != default_allocator_proc || context.allocator.data return true;
    storage := cast(*Temporary_Storage_Paged_Alloc) context.temporary_storage;
    return storage && storage.overflow_allocator.proc
        && (storage.overflow_allocator.proc != default_allocator_proc || storage.overflow_allocator.data);
}

print_bindings :: (generation: *Generator_State, bindings: *Current_Bindings) {
    defer reset_macro_publication(generation);
    while true {
        if !bindings.globals_settled {
            current_bindings_dispose(bindings);
            if !settle_graph_type_dependencies(generation, final_bindings = bindings) return;
        }
        if !prepare_function_bodies(generation, bindings) return;
        // Admission and callback edits can introduce new functions, even
        // in an already traversed scope. READY functions aren't reselected.
        if bindings.globals_settled break;
    }
    if !prepare_macro_publications(generation, bindings) return;
    // The draft follows captured argument expressions and type edges. Check
    // them after the last callback and before traversing those edges.
    may_reenter := draft_can_call_user_code(generation);
    if !validate_captured_function_uses(generation, bindings, may_reenter) return;
    plan: Generation_Draft;
    init_generation_draft(generation, *plan);
    defer dispose_generation_draft(generation, *plan);
    if !materialize_c_macro_values(generation, bindings, *plan) return;
    generator := generation.generator;
    options := *generator.options;
    builder := *generation.output;
    records: Prepared_C_Record_Builder;
    if !initialize_prepared_c_record_builder(*records, generation) {
        report_error(generation, "Bindings_Generator: could not initialize physical record preparation.");
        return;
    }
    defer dispose_prepared_c_record_builder(*records);
    if !prepare_terminal_record_layouts(generation, *records, *plan)
        || !stage_record_body_owners(
            generation, bindings, *records, *plan,
        )
    {
        report_error(generation, "Bindings_Generator: could not prepare terminal C record layouts and output owners.");
        return;
    }

    candidate_bindings: Current_Bindings;
    render_bindings := bindings;
    defer if render_bindings != bindings current_bindings_dispose(render_bindings);
    render_members := generator.global_scope.members;
    if plan.candidate_members.allocated {
        built := current_bindings_build(
            *candidate_bindings, plan.candidate_members,
            generation.allocator, generator,
        );
        if !built.succeeded {
            current_bindings_dispose(*candidate_bindings);
            report_error(generation, built.cause);
            return;
        }
        render_bindings = *candidate_bindings;
        render_members = plan.candidate_members;
        if !may_reenter candidate_bindings.draft_globals = bindings;
    }
    // Macro and default replacements stay in the draft until publication.
    // Only added body owners or user code can change the validated view.
    if render_bindings != bindings || may_reenter {
        if !validate_captured_function_uses(generation, render_bindings, may_reenter) return;
    }

    // Argument selectors and dependency visitors can still run after
    // will_print_bindings. Never apply old symbol maps to a different file.
    if !validate_library_providers(generation) || !validate_library_identifiers(generation) return;

    if options.add_generator_command {
        append(builder, "//\n// This file was auto-generated using the following command:\n//\n// ");
        command := generator_command(generation);
        if !generation.success return;
        if !command {
            report_error(generation, "Bindings_Generator: could not format the generator command.");
            return;
        }
        append(builder, command);
        append(builder, "\n//\n\n\n\n");
    }
    if options.header {
        append(builder, options.header);
        if !ends_with(options.header, "\n") append(builder, "\n");
        append(builder, "\n");
    }

    // Constants from #define come first, then everything else in source order.
    previous: *Declaration;
    for generation.generator.global_scope.members {
        if it.kind != .MACRO_DEFINITION || !is_printed(generation, it, *plan) continue;
        if previous && blank_line_between(generation, previous, it, .GLOBAL) append(builder, "\n");
        if !claim_printed_name(generation, *plan, it) return;
        print_comment(generation, builder, it.comment, "");
        print_to_builder(builder, "% :: ", it.output_name);
        value := prepared_declaration_expression(*plan, it);
        if value.kind == .PARENTHESES value = (cast(*Parentheses) value).inner;
        print_macro_expression(
            generation, builder, value, info_of(generation, it), render_bindings,
            *records, *plan,
        );
        append(builder, ";\n");
        generation.emitted_declarations += 1;
        previous = it;
    }
    if previous append(builder, "\n");

    previous = null;
    for render_members {
        if it.kind == .MACRO_DEFINITION continue;
        // A nameless record body is printed inline at its field or typedef;
        // only a named record or a staged body owner can be declared here.
        if it.kind == .STRUCT && !it.output_name continue;
        if print_declaration(
            generation, builder, it, previous, *plan, render_bindings, *records,
        ) previous = it;
    }

    // Declarations are public; what follows belongs to the generated file.
    append(builder, "\n#scope_file\n\n");

    // External types are checked even when optional record checks are off.
    // Only the consumer sees definitions supplied by its enclosing module.
    checked_integer := false;
    checked_record := false;
    // A signature check can itself name another externally supplied type.
    check_index := 0;
    while check_index < generation.external_checks.count {
        owner := generation.external_checks[check_index];
        check_index += 1;
        info := info_of(generation, owner);
        // Unedited uses (notably return types) still refer to the typedef.
        // Its selected enum must actually have claimed this exact name.
        if info.emitted_integer_enum {
            provider := cast(*Enum) info.emitted_integer_enum;
            if map_find(*plan.printed_names, owner.output_name) == provider
                && prepared_prefix_enum_backing(*plan, provider) == provider.type continue;
        }
        if !claim_printed_name(generation, *plan, owner) return;
        if owner.kind == .STRUCT {
            if !print_external_cpp_record_check(generation, builder, cast(*Struct) owner, info, *checked_record) return;
            continue;
        }
        if info.external_callback {
            if !print_external_callback_check(generation, builder, owner, info, render_bindings, *records, *plan) return;
            continue;
        }
        if !checked_integer {
            checked_integer = true;
            append(builder, #string CHECK_INTEGER
__bindings_generator_integer_matches :: (actual: Type, expected: Type) -> bool {
    info := cast(*Type_Info) actual;
    if info.type == .ENUM info = (cast(*Type_Info_Enum) info).internal_type;
    return info == cast(*Type_Info) expected;
}
CHECK_INTEGER
            );
        }
        name := owner.output_name;
        expected := info.external_integer;
        scalar := number_type_name(expected.number_flags);
        print_to_builder(builder, "#assert #exists(%), \"Supply omitted C typedef %.\";\n", name, name);
        print_to_builder(builder, "#assert size_of(%) == % && align_of(%) == %;\n", name, expected.size, name, expected.alignment);
        print_to_builder(builder, "#assert #run __bindings_generator_integer_matches(%, %), \"Expected % or an enum backed by % for %.\";\n", name, scalar, scalar, scalar, name);
    }

    struct_checks: String_Builder;
    struct_checks.allocator = generation.allocator;
    defer free_buffers(*struct_checks);
    if options.generate_compile_time_struct_checks
        && !print_struct_checks(generation, *struct_checks, *plan, *records)
    {
        return;
    }
    has_checks := builder_string_length(*struct_checks) > 0;
    if has_checks append(builder, "#import \"Basic\"; // For assert\n\n");

    if options.generate_library_declarations {
        for library, index: generator.libraries {
            data: Windows_Data_Library;
            if index < plan.windows_data.count data = plan.windows_data[index];
            imported := data.primary && data.primary.* == .DLL_IMPORT;
            print_library(builder, options, library, library.identifier, imported);
            if data.companion print_library(builder, options, library, data.companion, !imported);
        }
        append(builder, "\n");
    }

    if options.footer {
        append(builder, options.footer);
        if !ends_with(options.footer, "\n") append(builder, "\n");
    }

    if has_checks {
        if options.footer append(builder, "\n");
        append(builder, #string CHECK_ROWS
__bindings_generator_HT :: #import "Hash_Table";
#run {
    // Expand Basic.assert once per diagnostic shape, not once per record.
    __bindings_generator_check_layout :: (valid: bool, failure: string, loc := #caller_location) {
        assert(valid, failure, loc = loc);
    }
    __bindings_generator_check_dimension :: (actual: s64, expected: s64, message: string, loc := #caller_location) {
        assert(actual == expected, message, actual, loc = loc);
    }
    __bindings_generator_row :: struct { name: string; offset, size: s64; }
    __bindings_generator_check_rows :: (info: *Type_Info_Struct, expected: []__bindings_generator_row, slots: []s64) -> string {
        // Match ordinary fields in order without allocating. Keep the original
        // indices for nested checks, even when constants precede a field.
        matched: s64;
        trailing: *Type_Info_Struct_Member;
        ordered := true;
        for * member, j: info.members {
            if member.flags & .CONSTANT continue;
            if matched == expected.count {
                if trailing { ordered = false; break; }
                trailing = member;
                continue;
            }
            row := expected[matched];
            if member.name != row.name { ordered = false; break; }
            if member.offset_in_bytes != row.offset || member.type.runtime_size != row.size
                return tprint("% has an unexpected reflected offset or size.", row.name);
            slots[matched] = j;
            matched += 1;
        }
        // Allow one alignment-only tail, but still detect duplicate names.
        if ordered && matched == expected.count {
            if !trailing return "";
            duplicate := false;
            for expected if it.name == trailing.name { duplicate = true; break; }
            if !duplicate return "";
        }
        // Anonymous promotions and synthetic fields need a lookup by name.
        // Index only the expected names, counting duplicate matches as errors.
        by_name: __bindings_generator_HT.Table(string, s64);
        defer __bindings_generator_HT.deinit(*by_name);
        for row, i: expected { __bindings_generator_HT.table_add(*by_name, row.name, i); slots[i] = -1; }
        for * member, j: info.members {
            if member.flags & .CONSTANT continue;
            found, i := __bindings_generator_HT.table_find(*by_name, member.name);
            if !found continue;
            row := expected[i];
            if slots[i] >= 0 return tprint("% is duplicated in Type_Info.", row.name);
            if member.offset_in_bytes != row.offset || member.type.runtime_size != row.size
                return tprint("% has an unexpected reflected offset or size.", row.name);
            slots[i] = j;
        }
        for slots if it < 0 return tprint("% is missing in Type_Info.", expected[it_index].name);
        return "";
    }
CHECK_ROWS
        );
        append(builder, operation_builder_string(generation, *struct_checks));
        append(builder, "}\n\n");
    }
    if builder.failed {
        if generation.success report_error(generation, "Bindings_Generator: could not render the complete generated output.");
        return;
    }
    if !generation.success return;
    publish_generation_draft(generation, *plan);
}

// The command that ran the generator. Compile-time code cannot read the
// compiler's command line here, so under #run it is just "jai".
generator_command :: (generation: *Generator_State) -> string {
    if #compile_time return "jai";
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    append(*builder, "jai");
    arguments := get_command_line_arguments();
    defer array_free(arguments);
    if arguments.count > 1 {
        for index: 1..arguments.count - 1 {
            append(*builder, " ");
            append(*builder, arguments[index]);
        }
    }
    if arguments.count == 1 {
        append(*builder, " ");
        append(*builder, path_filename(arguments[0]));
    }
    return operation_builder_string(generation, *builder);
}

// Prints one global declaration, with the blank line that separates it from
// the previous one. Returns whether anything was printed.
print_declaration :: (
    generation: *Generator_State,
    builder: *String_Builder,
    decl: *Declaration,
    previous: *Declaration,
    plan: *Generation_Draft,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
) -> bool {
    generator := generation.generator;
    options := *generator.options;
    if decl.kind == .ENUM
        && prepared_prefix_enum_is_omitted(plan, cast(*Enum) decl)
    {
        return false;
    }
    if decl.decl_flags & .OMIT_FROM_OUTPUT return false;
    inline_body := inline_typedef_body(decl);
    if inline_body && inline_body.decl_flags & .OMIT_FROM_OUTPUT return false;

    if decl.private_jai_type_alias && (decl.kind == .STRUCT || decl.kind == .TYPEDEF) {
        if previous append(builder, "\n");
        if !claim_printed_name(generation, plan, decl) return false;
        if !(decl.decl_flags & .EXPORT_EXTERNAL_TYPE_ALIAS) append(builder, "#scope_file\n");
        print_to_builder(builder, "% :: %;\n", decl.output_name, decl.private_jai_type_alias);
        if !(decl.decl_flags & .EXPORT_EXTERNAL_TYPE_ALIAS) append(builder, "#scope_export\n");
        generation.emitted_declarations += 1;
        return true;
    }

    // A standalone alias has no field on which to express #align. Wait
    // until publication: omitted, external and visitor-replaced definitions
    // do not emit the original C alias.
    if decl.kind == .TYPEDEF || decl.kind == .STRUCT || decl.kind == .ENUM {
        info := info_of(generation, decl);
        if info && info.typedef_alignment && info.source_type_graph == decl.type
            && !comment_only_typedef(bindings, decl)
        {
            report_error(generation,
                "Bindings_Generator: C typedef % requires alignment %, which a standalone Jai alias cannot preserve.",
                decl.name, info.typedef_alignment,
            );
            return false;
        }
    }

    body: String_Builder;
    body.allocator = generation.allocator;
    defer free_buffers(*body);
    staged_body_owner := is_staged_body_owner(plan, decl);
    if staged_body_owner append(*body, "#scope_module\n");

    if decl.kind == {
        case .STRUCT;
            print_struct(
                generation, *body, cast(*Struct) decl, plan, bindings, records,
            );
        case .ENUM;
            e := cast(*Enum) decl;
            if !e.enumerates.count && (e.flags & .IS_ANONYMOUS) return false;
            print_enum(generation, *body, e, plan, bindings, records);
        case .TYPEDEF;
            typedef := cast(*Typedef) decl;
            if comment_only_typedef(bindings, decl) {
                print_to_builder(*body, "// % :: va_list;\n", decl.output_name);
            } else {
                print_to_builder(*body, "% :: ", decl.output_name);
                if typedef.flags & .ISA           append(*body, "#type,isa ");
                else if typedef.flags & .DISTINCT append(*body, "#type,distinct ");
                print_type_to_builder_for_generation(
                    *body, decl.type, decl, generation, bindings, records, plan,
                    .TYPE_DECLARATION,
                );
                append(*body, ";\n");
            }
        case .FUNCTION;
            print_function(
                generation, *body, cast(*Function) decl, plan, bindings, records,
            );
        case .DECLARATION;
            if !print_variable(
                generation, *body, decl, bindings, records, plan,
            ) return false;
        case .NAMESPACE;
            n := cast(*Namespace) decl;
            inner_previous: *Declaration;
            printed := false;
            for n.declarations {
                if print_declaration(
                    generation, *body, it, inner_previous, plan, bindings, records,
                ) {
                    inner_previous = it;
                    printed = true;
                }
            }
            if !printed return false;
            if previous append(builder, "\n");
            append(builder, operation_builder_string(generation, *body));
            return true;
        case;
            return false;
    }

    if staged_body_owner append(*body, "#scope_export\n");
    if inline_body && generation.success && !body.failed {
        record := prepare_c_record(records, inline_body);
        if record && record.body_owner == decl {
            if !print_prepared_c_bitfield_accessors(generation, *body, record, bindings, records, plan)
                || !print_prepared_c_flexible_accessors(generation, *body, record, bindings, records, plan)
                body.failed = true;
        }
    }
    if body.failed {
        if generation.success
            report_error(generation, "Bindings_Generator: could not render declaration %.", decl.name);
        return false;
    }
    if !builder_string_length(*body) return false;
    if !claim_printed_name(generation, plan, decl) return false;
    if previous && (blank_line_between(generation, previous, decl, .GLOBAL) || ends_with_block(previous)) append(builder, "\n");
    print_comment(generation, builder, decl.comment, "");
    append(builder, operation_builder_string(generation, *body));
    generation.emitted_declarations += 1;
    return true;
}

// A declaration printed as a multi-line block ends its paragraph.
ends_with_block :: (decl: *Declaration) -> bool {
    if decl.kind == .ENUM return true;
    if decl.kind != .STRUCT return false;
    s := cast(*Struct) decl;
    return !(s.decl_flags & .IS_FORWARD_DECLARATION) || s.declarations.count > 0;
}

print_library :: (
    builder: *String_Builder, options: *Generate_Bindings_Options,
    library: Generator_Library, identifier: string, imported: bool,
) {
    prefix := options.generated_library_path_prefix;
    system := !project_library_request(library.filename, prefix, library.is_system);
    directive := "#library";
    if imported {
        directive = ifx system then "#library,system,no_static_library" else "#library,no_static_library";
    } else if system directive = "#library,system";
    // A static archive named stem.dll.lib already wins normal MSVC lookup;
    // reversing the order would switch to a neighboring stem.lib.
    else if library.is_static && !(options.os == .WINDOWS && ends_with_nocase(library.path, ".dll.lib")) {
        directive = "#library,no_dll";
    }
    print_to_builder(builder, "% :: % ", identifier, directive);
    append_jai_string_literal(builder, prefix, library_declaration_path(library, prefix));
    append(builder, ";\n");
}

// A single COFF archive can contain both ordinary objects and short
// imports. Keep the public generator graph intact and refer to the same
// archive via a second file-private handle only if both modes are used.
windows_data_identifier :: (
    generation: *Generator_State, bindings: *Current_Bindings,
    plan: *Generation_Draft, decl: *Declaration, identifier: string,
) -> string {
    index := decl.library_index;
    if index < 0 || index >= generation.library_symbols.count return identifier; // visitor-supplied
    storage := cast(*Windows_Storage) map_find(*generation.library_symbols[index], decl.foreign_name);
    if !storage return identifier; // no inspected provider
    library := generation.generator.libraries[index];
    if storage.* == .DLL_IMPORT && project_library_stem(library.filename)
        && path_filename(library.path) == path_filename(library.filename)
        && project_library_request(library.filename, generation.generator.options.generated_library_path_prefix, library.is_system)
    {
        // no_static_library on a stem intentionally skips the exact file.
        report_error(generation, "Bindings_Generator: % imports % but its name is a library stem. Give the import archive an explicit .lib extension and request that filename.", library.path, decl.foreign_name);
        return "";
    }
    if !plan.windows_data.data {
        plan.windows_data = NewArray(generation.library_symbols.count, Windows_Data_Library, allocator = generation.allocator);
        if !plan.windows_data.data {
            report_error(generation, "Bindings_Generator: could not record Windows library data storage.");
            return "";
        }
    }
    data := *plan.windows_data[index];
    if !data.primary data.primary = storage;
    if data.primary.* == storage.* return identifier;
    if !data.companion {
        purpose := ifx storage.* == .DLL_IMPORT then "dll_import" else "direct";
        data.companion = private_output_name(generation, bindings, plan, purpose);
    }
    return data.companion;
}

print_variable :: (
    generation: *Generator_State,
    builder: *String_Builder,
    decl: *Declaration,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    plan: *Generation_Draft,
) -> bool {
    generator := generation.generator;
    if generator.options.omit_global_declarations && decl.foreign_name return false;
    print_to_builder(builder, "%: ", decl.output_name);
    if !print_type_to_builder_for_generation(
        builder, decl.type, decl, generation, bindings, records, plan,
        .OBJECT_STORAGE,
    ) return false;
    if decl.foreign_name {
        identifier := library_identifier(generation, decl);
        if !generation.success return false;
        if generator.options.os == .WINDOWS && generator.options.generate_library_declarations {
            identifier = windows_data_identifier(generation, bindings, plan, decl, identifier);
            if !generation.success return false;
        }
        print_to_builder(builder, " #elsewhere %", identifier);
        if decl.foreign_name != decl.output_name {
            append(builder, " ");
            append_jai_string_literal(builder, decl.foreign_name);
        }
    }
    append(builder, ";\n");
    return true;
}

// Enter a fresh frame *after* observation starts. This keeps the callback's
// own locals and Context writes distinct from edits through saved pointers.
observed_arguments :: (
    options: *Generate_Bindings_Options, function: *Function,
    type: *Function_Type, mode: Arg_Print_Mode, caller: Context,
) -> [] *Declaration, bool #no_context {
    scope := basic_begin_prior_write_observation();
    return invoke_argument_selector(scope, options, function, type, mode, caller);
}

invoke_argument_selector :: (
    scope: u64, options: *Generate_Bindings_Options, function: *Function,
    type: *Function_Type, mode: Arg_Print_Mode, caller: Context,
) -> [] *Declaration, bool #no_context {
    callback_context := caller;
    push_context callback_context {
        returned := options.get_func_args_for_printing(function, type, mode);
        tag, complete := basic_poll_observation(scope);
        basic_end_observation(scope);
        return returned, complete && !tag;
    }
}

// Bind and publish macros in the selected signature's view. Even an identity
// selector can introduce a local that hides a macro dependency. Only retain
// the global work if neither the establishing nor the next view shadows it.
settle_function_inputs :: (
    generation: *Generator_State, function: *Function, mode: Arg_Print_Mode,
    selected: [] *Declaration, initial: *Current_Bindings, bindings: *Current_Bindings,
    reusable_globals: *Current_Bindings, callback: bool,
) -> bool {
    if !generation.success return false;
    // The inner call captures argument spellings, not a signature. It
    // has no lookup view in which to admit types or publish macros.
    if mode == .INNER_WRAPPER_CALL return true;
    globals := initial.globals;
    recording: *Signature_Closure;
    notices := generation.unsupported_notices;
    if callback && reusable_globals {
        if !globals || (globals.signature && (!signature_sources_match(globals.signature.sources, *generation.parse)
            || !signature_is_disjoint(globals.signature, initial)))
            discard_signature_closure(reusable_globals);
        if globals && !globals.signature {
            recording = New(Signature_Closure, allocator = generation.allocator);
            if recording {
                recording.sources = signature_sources(*generation.parse);
                initial.collect = recording;
            }
        }
    }
    defer {
        initial.collect = null;
        bindings.collect = null;
        if recording free(recording, generation.allocator);
    }
    if !settle_graph_type_dependencies(
        generation, selected, bindings, function, mode,
        ifx initial.generator then initial else null, reusable_globals,
    ) return false;
    if !callback return generation.success;
    // Admissions discard the borrowed view and visit the new graph. An
    // unsplit signature has its own scope.
    if !bindings.globals return prepare_macro_publications(generation, bindings);
    if globals.signature && signature_sources_match(globals.signature.sources, *generation.parse) {
        // Summary accounting must include each publication. A real logger
        // or a request to print these notices always takes the ordinary path.
        generation.unsupported_notices += globals.signature.notices;
        return generation.success;
    }
    discard_signature_closure(globals);
    before_publication := generation.unsupported_notices;
    if !prepare_macro_publications(generation, bindings) return false;
    if recording && notices == before_publication
        && signature_sources_match(recording.sources, *generation.parse)
        && signature_is_disjoint(recording, bindings)
    {
        recording.notices = generation.unsupported_notices - before_publication;
        if !recording.notices || !generation.generator.options.log_unsupported {
            globals.signature = recording;
            recording = null;
        }
    }
    return generation.success;
}

// A selector may invalidate lookup and publication without invalidating the
// *next* selector's text coverage. The global walk reaches method parameters
// and record fields not present in the name index, never detached results.
Selector_Batch :: struct {
    globals: *Current_Bindings;
    frozen: Callback_Text_Walk;
    layouts: Prepared_C_Record_Builder;
    layout_sources: Signature_Sources;
}

function_arguments :: (
    generation: *Generator_State,
    function: *Function,
    mode: Arg_Print_Mode,
    selected: *[..] *Declaration,
    bindings: *Current_Bindings,
    selectors: *Selector_Batch = null,
) -> bool, Function_Emission_Use_Index {
    selected.count = 0;
    if !generation.success return false, .{};
    type := function.type.type_of_function;
    reusable_globals := ifx selectors then selectors.globals else null;
    text_sources: Signature_Sources;
    callback := generation.generator.options.get_func_args_for_printing;
    if callback {
        returned: [] *Declaration;
        // The observation ends on selector return. Allocation, formatting
        // or logging hooks could edit the graph during later preparation.
        if #compile_time && reusable_globals && !context.logger && !draft_can_call_user_code(generation) {
            unchanged: bool;
            returned, unchanged = observed_arguments(*generation.generator.options, function, type, mode, context);
            // A callback can edit any saved declaration or replace itself.
            // Drop borrowed indexes before following any edge after a write
            // or an uncertain handoff, including reentrant native code.
            proof := reusable_globals.signature;
            stale := proof && !signature_sources_match(proof.sources, *generation.parse);
            if !unchanged || stale clear_callback_text_walk(*selectors.frozen);
            if !unchanged || stale || !proof current_bindings_dispose(reusable_globals);
            if !unchanged {
                reusable_globals = null;
                // The callback could have installed an overflow hook in
                // shared temporary storage. Recheck before acquiring text.
                if mode != .INNER_WRAPPER_CALL || draft_can_call_user_code(generation)
                    selectors = null;
            }
        } else {
            if selectors clear_callback_text_walk(*selectors.frozen);
            selectors = null;
            if reusable_globals current_bindings_dispose(reusable_globals);
            reusable_globals = null;
            callback_context := context;
            push_context callback_context {
                returned = callback(function, type, mode);
            }
        }
        // Mixed roots can affect source demands. Keep the final global
        // settlement even if every selector turns out to be read-only.
        if reusable_globals reusable_globals.globals_settled = false;
        // Even a read-only callback can return fresh, detached arguments.
        // Freeze them before dependency settlement can invoke another visitor.
        for returned array_add(selected, it);
        covered: *Address_Map;
        if selectors {
            text_sources = signature_sources(*generation.parse);
            covered = *selectors.frozen.declarations;
            if !covered.count && !freeze_callback_literal_text(generation, walk = *selectors.frozen) return false, .{};
        }
        if !freeze_callback_literal_text(generation, selected.*, covered = covered) return false, .{};
    } else {
        for type.arguments array_add(selected, it);
    }
    callback_members: [..] *Declaration;
    callback_members.allocator = generation.allocator;
    defer array_free(callback_members);
    if mode == .FOREIGN_DECLARATION {
        for selected.* array_add(*callback_members, it);
        if !collect_callback_type_owners(
            generation, type.return_type, *callback_members, .C_RESULT,
        ) return false, .{};
        for selected.* if it.type
            && !collect_callback_type_owners(
                generation, it.type, *callback_members, .C_PARAMETER,
            ) return false, .{};
        for selected.* if it.expression {
            // Default capture can replace a constructor projection and
            // evaluate source demands against the signature's local names.
            if reusable_globals reusable_globals.globals_settled = false;
            if !collect_callback_expression_owners(
                generation, it.expression, *callback_members,
            ) return false, .{};
        }
    } else if mode == .OUTER_WRAPPER {
        for selected.* array_add(*callback_members, it);
        if !collect_callback_type_owners(
            generation, type.return_type, *callback_members,
            .JAI_WRAPPER_VALUE,
        ) return false, .{};
        for selected.* if it.type
            && !collect_callback_type_owners(
                generation, it.type, *callback_members,
                .JAI_WRAPPER_VALUE,
            ) return false, .{};
    }
    callback_bindings: Current_Bindings;
    callback_binding_view := bindings;
    if mode != .INNER_WRAPPER_CALL {
        callback_binding_result := function_bindings_build(
            generation, *callback_bindings, callback_members,
            reusable_globals,
        );
        if !callback_binding_result.succeeded {
            current_bindings_dispose(*callback_bindings);
            report_error(generation, callback_binding_result.cause);
            return false, .{};
        }
        callback_binding_view = *callback_bindings;
    }
    placements := generation.parse.placed.count;
    selected_use := capture_function_emission_use(
        generation, function, type, mode, selected.*,
        callback_binding_view,
    );
    if !generation.success || !selected_use.owner {
        if mode != .INNER_WRAPPER_CALL
            current_bindings_dispose(*callback_bindings);
        return false, .{};
    }
    // A default can place a source owner while it is being captured. Even
    // without a visitor the pre-capture view would now miss that owner.
    if placements != generation.parse.placed.count {
        current_bindings_dispose(*callback_bindings);
        if reusable_globals current_bindings_dispose(reusable_globals);
    }
    settled := settle_function_inputs(
        generation, function, mode, selected.*, *callback_bindings, bindings,
        reusable_globals, callback != null,
    );
    current_bindings_dispose(*callback_bindings);
    if !settled return false, .{};
    if selectors && selectors.frozen.declarations.count {
        // Inner capture never invokes dependency visitors. Only signatures
        // need a settlement proof in addition to the fresh text walk.
        if !callback || !signature_sources_match(text_sources, *generation.parse)
            || (mode != .INNER_WRAPPER_CALL && !reusable_globals.signature)
            clear_callback_text_walk(*selectors.frozen);
    }
    if mode == .FOREIGN_DECLARATION
        && !validate_default_casts(
            generation, bindings, selected.*, cast(*Declaration) function,
            macros_prepared = callback != null,
        )
    {
        return false, .{};
    }
    accepted := admit_function_emission_use(
        generation, bindings, function, mode, selected.*, selected_use, selectors,
    );
    if !accepted return false, .{};
    return true, selected_use;
}

print_function :: (
    generation: *Generator_State,
    builder: *String_Builder,
    function: *Function,
    plan: *Generation_Draft,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
) {
    if !function.type || !function.type.type_of_function return;
    if !prepare_function_body(generation, function) return;
    info := info_of(generation, cast(*Declaration) function);
    if !info || !info.prepared_function_emission {
        report_error(generation, "Bindings_Generator: prepared function has no selected-use payload.");
        builder.failed = true;
        return;
    }
    emission := info.prepared_function_emission;
    if !emission.text {
        text: String_Builder;
        text.allocator = generation.allocator;
        defer free_buffers(*text);
        if !render_function_body(
            generation, *text, function, emission, plan, bindings, records,
        ) return;
        if text.failed || !generation.success {
            if generation.success
                report_error(generation, "Bindings_Generator: could not render captured function uses.");
            builder.failed = true;
            return;
        }
        emission.text = operation_builder_string(generation, *text);
        if !generation.success return;
    }
    append(builder, emission.text);
}

find_function_emission_use :: (
    generation: *Generator_State,
    emission: *Prepared_Function_Emission,
    mode: Arg_Print_Mode,
) -> Function_Emission_Use_Index {
    if !emission return .{};
    selected: Function_Emission_Use_Index;
    for index: 0..emission.function_uses.count - 1 {
        if emission.function_uses[index].mode != mode continue;
        if selected.owner {
            report_error(
                generation,
                "Bindings_Generator: function % has multiple captured % uses.",
                emission.function.output_name, mode,
            );
            return .{};
        }
        selected = .{owner = emission, value = index};
    }
    if !selected.owner && generation.success {
        report_error(
            generation,
            "Bindings_Generator: function % has no captured % use.",
            emission.function.output_name, mode,
        );
    }
    return selected;
}

render_function_body :: (
    generation: *Generator_State,
    builder: *String_Builder,
    function: *Function,
    emission: *Prepared_Function_Emission,
    plan: *Generation_Draft,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
) -> bool {
    if !generation.success || !function || !emission
        || emission.function != function
    {
        if generation.success
            report_error(generation, "Bindings_Generator: function renderer received mismatched selected products.");
        builder.failed = true;
        return false;
    }
    foreign_index := find_function_emission_use(
        generation, emission, .FOREIGN_DECLARATION,
    );
    if !generation.success || !foreign_index.owner return false;
    foreign := foreign_index.owner.function_uses[foreign_index.value];
    if !foreign.function_type_form
        || foreign.function_type_form.kind != .FUNCTION
    {
        report_error(generation, "Bindings_Generator: captured foreign declaration has no function type.");
        builder.failed = true;
        return false;
    }
    foreign_arguments := function_emission_arguments(
        generation, foreign_index,
    );
    if !generation.success return false;

    foreign_name := foreign.output_name;
    if foreign.printf_wrapper {
        foreign_name = format_operation_string(
            generation, "%_CFormat", foreign.output_name,
        );
    } else if foreign.decl_flags & .NEEDS_ARGUMENT_WRAPPER {
        // A distinct foreign name prevents the wrapper calling itself.
        foreign_name = format_operation_string(
            generation, "%_CArguments", foreign.output_name,
        );
    }
    if !generation.success || !foreign_name return false;

    print_to_builder(builder, "% :: ", foreign_name);
    if !print_function_emission_signature(
        generation, builder, emission, foreign_index, bindings, records,
        plan, omit_void_return = true,
    ) return false;
    print_to_builder(builder, " #foreign %", foreign.library_identifier);
    if foreign.foreign_name && foreign.foreign_name != foreign_name {
        append(builder, " ");
        append_jai_string_literal(builder, foreign.foreign_name);
    }
    append(builder, ";\n");

    foreign_signature := foreign.function_type_form.data.function;
    foreign_returns := !emitted_function_return_is_void(
        foreign_signature.return_type,
    );
    // A reference binds a fresh temporary for this call. Keep the pointer
    // overload intact and take the address of the value parameter only inside
    // the wrapper, never in the declaration's default expression.
    if foreign.reference_wrapper {
        print_to_builder(builder, "% :: ", foreign.output_name);
        if !print_function_emission_signature(
            generation, builder, emission, foreign_index, bindings, records,
            plan, omit_void_return = true, reference_wrapper = true,
        ) return false;
        append(builder, " #no_context {\n    ");
        if foreign_returns append(builder, "return ");
        print_to_builder(builder, "%(", foreign_name);
        for argument, index: foreign_arguments {
            if index append(builder, ", ");
            if argument.reference_default append(builder, "*");
            append(builder, foreign_signature.arguments[index].output_name);
        }
        append(builder, ");\n}\n");
    }
    if foreign.printf_wrapper {
        format_index := foreign_arguments.count - 1;
        format_name := foreign_signature.arguments[format_index].output_name;
        print_to_builder(builder, "% :: (", foreign.output_name);
        for index: 0..foreign_arguments.count - 1 {
            argument := foreign_arguments[index];
            selected_argument := foreign_signature.arguments[index];
            if index append(builder, ", ");
            if index == format_index {
                print_to_builder(builder, "%: string", format_name);
            } else {
                if !require_emitted_c_type(
                    generation, bindings, records, selected_argument.type,
                    .JAI_WRAPPER_VALUE, argument.declaration,
                ) return false;
                print_to_builder(builder, "%: ", selected_argument.output_name);
                if !print_emitted_c_type_syntax(
                    generation, builder, selected_argument.type,
                    .JAI_WRAPPER_VALUE, bindings, records,
                    argument.declaration, plan, "", false,
                ) return false;
            }
        }
        if foreign_arguments.count append(builder, ", ");
        append(builder, "__args: ..Any)");
        if foreign_returns {
            if !require_emitted_c_type(
                generation, bindings, records,
                foreign_signature.return_type, .JAI_WRAPPER_VALUE,
                cast(*Declaration) function,
            ) return false;
            append(builder, " -> ");
            if !print_emitted_c_type_syntax(
                generation, builder, foreign_signature.return_type,
                .JAI_WRAPPER_VALUE, bindings, records,
                cast(*Declaration) function, plan, "", false,
            ) return false;
        }
        append(builder, " {\n");
        append(builder, "    __bindings_generator_Basic :: #import \"Basic\";\n    ");
        if foreign_returns append(builder, "return ");
        print_to_builder(builder, "%(", foreign_name);
        for index: 0..format_index - 1 {
            if index append(builder, ", ");
            append(builder, foreign_signature.arguments[index].output_name);
        }
        if format_index append(builder, ", ");
        append(builder, "\"%s\", __bindings_generator_Basic.tprint_c_string(");
        print_to_builder(builder, "%, ..__args));\n", format_name);
        append(builder, "} @PrintLike\n");
    }

    if foreign.decl_flags & .NEEDS_ARGUMENT_WRAPPER {
        outer_index := find_function_emission_use(
            generation, emission, .OUTER_WRAPPER,
        );
        if !generation.success || !outer_index.owner return false;
        outer := outer_index.owner.function_uses[outer_index.value];
        print_to_builder(builder, "% :: ", outer.output_name);
        if !print_function_emission_signature(
            generation, builder, emission, outer_index, bindings, records,
            plan, omit_void_return = true,
        ) return false;
        append(builder, " #no_context {\n    ");

        inner_index := find_function_emission_use(
            generation, emission, .INNER_WRAPPER_CALL,
        );
        if !generation.success || !inner_index.owner return false;
        inner_arguments := function_emission_arguments(
            generation, inner_index,
        );
        if !generation.success return false;
        if !emitted_function_return_is_void(
            foreign_signature.return_type,
        ) append(builder, "return ");
        print_to_builder(builder, "%(", foreign_name);
        // A callback can expand a Jai string into byte pointers. The data
        // pointer is *u8 even on targets where plain C char is signed. Keep
        // the foreign signature intact and convert at the call boundary.
        needs_byte_conversion := false;
        has_string := false;
        for outer.function_type_form.data.function.arguments {
            if it.type.kind == .JAI_STRING has_string = true;
        }
        for index: 0..inner_arguments.count - 1 {
            if index append(builder, ", ");
            argument := inner_arguments[index];
            expression := function_emission_argument_name(
                generation, argument.name, argument.output_name, index,
            );
            if has_string && index < foreign_signature.arguments.count {
                target := foreign_signature.arguments[index].type;
                if target.kind == .POINTER && target.data.pointer_to.kind == .NUMBER
                    && target.data.pointer_to.data.number_flags == (Number_Flags._8BIT | .SIGNED)
                {
                    needs_byte_conversion = true;
                    print_to_builder(builder, "__bindings_generator_char(%)", expression);
                    continue;
                }
            }
            append(builder, expression);
        }
        append(builder, ");\n");
        if needs_byte_conversion {
            // Only the consumer knows the types of callback expressions. Keep
            // normal *s8 argument checking (including null) and admit exactly
            // *u8 via a generic overload so null has one concrete destination.
            append(builder, "    __bindings_generator_char :: (p: *s8) -> *s8 #no_context { return p; }\n");
            append(builder, "    __bindings_generator_char :: (p: *$T) -> *s8 #no_context #modify { return T == u8; } { return cast(*s8) p; }\n");
        }
        append(builder, "}\n");
    }
    return generation.success && !builder.failed;
}

// Enums.

print_enum :: (
    generation: *Generator_State,
    builder: *String_Builder,
    e: *Enum,
    plan: *Generation_Draft,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
) {
    options := *generation.generator.options;
    values: [..] *Declaration;
    values.allocator = generation.allocator;
    defer array_free(values);
    for e.enumerates {
        if it.decl_flags & .OMIT_FROM_OUTPUT continue;
        array_add(*values, it);
    }

    if e.flags & .IS_ANONYMOUS || !e.output_name {
        // An unnamed C enum only introduces constants.
        previous: *Declaration;
        for values {
            if previous && enum_blank_line(generation, e, previous, it) append(builder, "\n");
            if !prepared_declaration_expression(plan, it) {
                report_error(
                    generation,
                    "Bindings_Generator: anonymous enum member % has no current value to emit after its expression was removed.",
                    it.name,
                );
                return;
            }
            if !claim_printed_name(generation, plan, it) return;
            print_to_builder(builder, "% :: ", it.output_name);
            print_enum_value(generation, builder, e, it, plan);
            append(builder, ";\n");
            previous = it;
        }
        return;
    }

    keyword := ifx e.flags & .IS_ENUM_FLAGS then "enum_flags" else "enum";
    print_to_builder(builder, "% :: % ", e.output_name, keyword);
    if !print_type_to_builder_for_generation(
        builder, prepared_prefix_enum_backing(plan, e), cast(*Declaration) e,
        generation, bindings, records, plan, .TYPE_DECLARATION,
    ) return;
    append(builder, " {\n");

    width := 0;
    for values width = max(width, it.output_name.count);
    previous: *Declaration;
    enum_index: s64;
    omitted_predecessor := false;
    for values {
        while enum_index < e.enumerates.count && e.enumerates[enum_index] != it {
            if e.enumerates[enum_index].decl_flags & .OMIT_FROM_OUTPUT
                omitted_predecessor = true;
            enum_index += 1;
        }
        if enum_index >= e.enumerates.count {
            report_error(generation, "Bindings_Generator: retained enum member % lost its source position.", it.name);
            return;
        }
        if previous && enum_blank_line(generation, e, previous, it) append(builder, "\n");
        print_to_builder(builder, "    %", it.output_name);
        append_padding(builder, width - it.output_name.count);
        // A removed initializer uses Jai's implicit enum sequence, never its old C value.
        if prepared_declaration_expression(plan, it) {
            append(builder, " :: ");
            print_enum_value(generation, builder, e, it, plan);
        } else if omitted_predecessor {
            report_error(
                generation,
                "Bindings_Generator: enum member % cannot use implicit sequencing after a member omitted from output.",
                it.name,
            );
            return;
        }
        append(builder, ";\n");
        previous = it;
        enum_index += 1;
    }

    renamed := false;
    for values if it.output_name != it.name { renamed = true; break; }
    if renamed && options.alias_original_enum_names {
        append(builder, "\n");
        width = 0;
        for values width = max(width, it.name.count);
        previous = null;
        for values {
            if previous && enum_blank_line(generation, e, previous, it) append(builder, "\n");
            print_to_builder(builder, "    %", it.name);
            append_padding(builder, width - it.name.count);
            print_to_builder(builder, " :: %;\n", it.output_name);
            previous = it;
        }
    }
    append(builder, "}\n");
}

enum_blank_line :: (generation: *Generator_State, e: *Enum, previous: *Declaration, next: *Declaration) -> bool {
    if !(e.flags & .MIMIC_SPACING) return false;
    a := info_of(generation, previous);
    b := info_of(generation, next);
    if !a || !b return false;
    return b.start_line > a.end_line + 1;
}

print_enum_value :: (
    generation: *Generator_State,
    builder: *String_Builder,
    e: *Enum,
    value: *Declaration,
    plan: *Generation_Draft,
) {
    expression := prepared_declaration_expression(plan, value);
    if !expression return;
    if expression.kind == .LITERAL {
        literal := cast(*Literal) expression;
        if literal.literal_kind == .INTEGER {
            staged := prepared_declaration_root(plan, value);
            constant: C_Integer_Value;
            if staged && staged.has_enum_constant {
                constant = staged.enum_constant;
            } else {
                info := info_of(generation, value);
                if !info || !info.has_enum_constant || literal.raw_value != info.enum_preview {
                    append(builder, literal.raw_value);
                    return;
                }
                constant = info.enum_constant;
            }
            backing := prepared_prefix_enum_backing(plan, e);
            backing_width := ifx backing && backing.size > 0
                then cast(u8) min(backing.size * 8, 64) else constant.type.width;
            if e.flags & .VALUES_IN_HEX {
                bits := ifx constant.type.is_signed
                    then cast,no_check(u64) c_integer_signed_value(constant)
                    else constant.bits;
                bits &= c_integer_mask(backing_width);
                print_to_builder(builder, "0x%", formatInt(bits, base = 16, digits_per_comma = 0));
            } else if prepared_prefix_enum_is_unsigned(plan, e) {
                print_to_builder(builder, "%", formatInt(
                    constant.bits & c_integer_mask(backing_width),
                    base = 10,
                    digits_per_comma = 0,
                ));
            } else {
                append(builder, c_integer_signed_jai_value(generation, c_integer_signed_value(constant)));
            }
            return;
        }
    }
    info := info_of(generation, value);
    scope := ifx info then info.source_context.lookup_scope else "";
    print_expression_for_generation(generation, builder, expression, plan, scope);
}

// Structs.

report_prepared_c_record_failure :: (
    generation: *Generator_State,
    builder: *String_Builder,
    plan: *Prepared_C_Record,
) {
    if !generation.success || !plan || !plan.record return;
    record_name := ifx plan.record.name then plan.record.name else "<anonymous>";
    member := ifx plan.failure_member
        then plan.failure_member
        else cast(*Declaration) plan.record;
    location_file: string;
    if member.location.file
        location_file = file_name_of(generation, member.location.file);
    if !generation.success return;
    if location_file {
        report_error(
            generation,
            "Bindings_Generator: C record % cannot reproduce member % at %:%:%.",
            record_name, member.name, location_file, member.location.line,
            member.location.column,
        );
    } else if member != cast(*Declaration) plan.record {
        report_error(
            generation,
            "Bindings_Generator: C record % cannot reproduce member % at line %:%.",
            record_name, member.name, member.location.line, member.location.column,
        );
    } else {
        report_error(
            generation,
            "Bindings_Generator: C record % has no exact emitted physical layout.",
            record_name,
        );
    }
    builder.failed = true;
}

prepared_anonymous_c_record_for_row :: (row: C_Physical_Row) -> *Prepared_C_Record {
    if row.role != .VALUE || !row.type || row.type.kind != .NOMINAL return null;
    nominal := row.type.data.nominal;
    if nominal.kind != .STRUCT || !nominal.declaration
        || nominal.declaration.kind != .STRUCT
        || !(nominal.declaration.decl_flags & .IS_ANONYMOUS)
    {
        return null;
    }
    return nominal.record;
}

print_prepared_c_record_body :: (
    generation: *Generator_State,
    builder: *String_Builder,
    plan: *Prepared_C_Record,
    indent: string,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
    allow_private_owner := false,
    packed_inner_body := false,
) -> bool {
    if !generation.success || !plan || !plan.layout_valid {
        if generation.success report_prepared_c_record_failure(generation, builder, plan);
        return false;
    }
    if plan.uses_packed_inner && !packed_inner_body {
        if !plan.packed_inner_name || !plan.packed_data_name || !plan.packed_view_name {
            report_error(generation, "Bindings_Generator: a packed record has incomplete emitted names.");
            builder.failed = true;
            return false;
        }
        print_to_builder(builder, "%% :: struct {\n", indent, plan.packed_inner_name);
        if !print_prepared_c_record_body(
            generation, builder, plan, concatenate(indent, "    "), bindings,
            records, macro_plan, allow_private_owner, true,
        ) {
            return false;
        }
        print_to_builder(builder, "%} #no_padding;\n", indent);
        print_to_builder(
            builder, "%#scope_module\n%%: %", indent, indent, plan.packed_data_name,
            plan.packed_inner_name,
        );
        if plan.alignment != 1 print_to_builder(builder, " #align %", plan.alignment);
        append(builder, ";\n");
        print_to_builder(builder, "%#scope_export\n", indent);
        print_to_builder(
            builder, "%#overlay(%) using %: %;\n", indent, plan.packed_data_name,
            plan.packed_view_name, plan.packed_inner_name,
        );
        return generation.success && !builder.failed;
    }

    rows := ifx packed_inner_body then plan.packed_inner_rows else plan.rows;
    width: s64;
    for rows {
        if it.name && !it.is_private && it.role != .ALIGNMENT_ONLY
            width = max(width, it.name.count);
    }
    previous_end_line: u32;
    has_previous_row := false;
    for rows {
        row := it;
        source_info := ifx row.source then info_of(generation, row.source) else null;
        start_line := ifx source_info then source_info.start_line else 0;
        end_line := ifx source_info then source_info.end_line else 0;
        if has_previous_row
            && ((row.role == .ALIGNMENT_ONLY && row.name == "_")
                || (start_line && generation.generator.options.mimic_spacing_flags & .STRUCT
                    && start_line > previous_end_line + 1))
        {
            append(builder, "\n");
        }
        trailing_comment := row.source && row.source.kind != .STRUCT
            && row.source.comment.text && !row.is_private
            && source_info && start_line >= row.source.location.line
            && generation.generator.options.try_to_preserve_comments;
        leading_comment := row.source && row.source.comment.text && !row.is_private
            && generation.generator.options.try_to_preserve_comments
            && !trailing_comment;
        if leading_comment && has_previous_row append(builder, "\n");
        if leading_comment
        {
            print_comment(generation, builder, row.source.comment, indent);
        }
        nested_record_plan := prepared_anonymous_c_record_for_row(row);
        if nested_record_plan && !nested_record_plan.layout_valid {
            report_prepared_c_record_failure(generation, builder, nested_record_plan);
            return false;
        }
        if nested_record_plan && nested_record_plan.body_owner_name {
            overlay_name := ifx plan_has_member_name(plan, "view")
                then c_record_private_name(generation, plan, "view")
                else copy_operation_string(generation, "view");
            if !overlay_name {
                report_error(generation, "Bindings_Generator: could not name an anonymous C record overlay.");
                builder.failed = true;
                return false;
            }
            print_to_builder(builder, "%#scope_module\n%%: %;\n", indent, indent, row.name, nested_record_plan.body_owner_name);
            print_to_builder(builder, "%#scope_export\n", indent);
            print_to_builder(
                builder, "%#overlay(%) using %: %;\n", indent, row.name,
                overlay_name, nested_record_plan.body_owner_name,
            );
            previous_end_line = end_line;
            continue;
        }
        if nested_record_plan {
            unnamed_anonymous_member := row.source && row.source.kind == .STRUCT
                && row.source.decl_flags & .IS_ANONYMOUS
                && !(row.source.decl_flags & .OMIT_FROM_OUTPUT);
            private_nested_record := row.is_private && !unnamed_anonymous_member;
            if private_nested_record
                append(builder, concatenate(indent, "#scope_module\n"));
            append(builder, indent);
            if row.source && row.source.kind != .STRUCT {
                if row.name {
                    if row.source.decl_flags & .QUALIFIER_USING
                        && !(row.source.decl_flags & .OMIT_FROM_OUTPUT)
                    {
                        append(builder, "using ");
                    }
                    append(builder, row.name);
                    append(builder, ":");
                    append_padding(builder, max(1, width - row.name.count + 1));
                }
            }
            print_record_open(builder, nested_record_plan.is_union, nested_record_plan.record.decl_flags);
            append(builder, "\n");
            if !print_prepared_c_record_body(
                generation, builder, nested_record_plan, concatenate(indent, "    "),
                bindings, records, macro_plan, allow_private_owner,
            ) {
                return false;
            }
            print_to_builder(builder, "%};\n", indent);
            if private_nested_record
                append(builder, concatenate(indent, "#scope_export\n"));
            previous_end_line = end_line;
            has_previous_row = true;
            continue;
        }
        if row.is_private append(builder, concatenate(indent, "#scope_module\n"));
        append(builder, indent);
        if row.name {
            if row.source && row.source.decl_flags & .QUALIFIER_USING && !row.is_private
                append(builder, "using ");
            append(builder, row.name);
            append(builder, ":");
            append_padding(builder, max(1, width - row.name.count + 1));
        }

        intrinsic_alignment: s64 = 1;
        if row.role == .VALUE {
            result := classify_emitted_c_type_for_use(
                generation, bindings, records, row.type, .OBJECT_STORAGE,
                row.source, row.is_private,
            );
            if result.representation == .UNSUPPORTED_REQUIRED {
                report_c_type_failure(
                    generation, .OBJECT_STORAGE, row.source, result,
                );
                builder.failed = true;
                return false;
            }
            if result.representation == .LAYOUT_STORAGE {
                if row.size <= 0 {
                    report_prepared_c_record_failure(generation, builder, plan);
                    return false;
                }
                print_to_builder(builder, "[%] u8", row.size);
            } else {
                _, intrinsic_alignment, _ = emitted_type_geometry(row.type);
                if !print_emitted_c_type_syntax(
                    generation, builder, row.type, .OBJECT_STORAGE, bindings,
                    records, row.source, macro_plan, indent, row.is_private,
                ) {
                    return false;
                }
            }
        } else if row.role == .FLEXIBLE_TAIL {
            element := emitted_c_flexible_array_element(row.type);
            if element {
                result := classify_emitted_c_type_for_use(
                    generation, bindings, records, element, .OBJECT_STORAGE,
                    row.source, row.is_private,
                );
                if result.representation == .UNSUPPORTED_REQUIRED {
                    report_c_type_failure(
                        generation, .OBJECT_STORAGE, row.source, result,
                    );
                    builder.failed = true;
                    return false;
                }
                append(builder, "[0] ");
                if c_type_has_typed_storage(result.representation) {
                    _, intrinsic_alignment, _ = emitted_type_geometry(element);
                    if !print_emitted_c_type_syntax(
                        generation, builder, element, .OBJECT_STORAGE, bindings,
                        records, row.source, macro_plan, indent, row.is_private,
                    ) {
                        return false;
                    }
                } else {
                    intrinsic_alignment = 1;
                    append(builder, "u8");
                }
            } else {
                append(builder, "[0] u8");
            }
        } else if row.role == .ALIGNMENT_ONLY {
            append(builder, "[0] u8");
        } else if row.role == .OPAQUE_STORAGE
            && emitted_c_type_is_target_pointer_storage(
                generation, row.type,
            )
        {
            // The source pointer geometry is exact; only its value/call form
            // is unavailable to Jai.
            append(builder, "*void");
            intrinsic_alignment = row.type.alignment;
        } else if row.size == 1 {
            append(builder, "u8");
        } else {
            print_to_builder(builder, "[%] u8", row.size);
        }

        if row.alignment != intrinsic_alignment
            print_to_builder(builder, " #align %", row.alignment);
        if row.source && !row.is_private {
            if row.source.decl_flags & .QUALIFIER_AS append(builder, " #as");
            if macro_plan && row.source.expression {
                append(builder, " = ");
                info := info_of(generation, row.source);
                expression := prepared_declaration_expression(macro_plan, row.source);
                print_expression_for_generation(
                    generation, builder, expression, macro_plan,
                    ifx info then info.source_context.lookup_scope else "",
                    records,
                );
            }
        }
        append(builder, ";");
        if trailing_comment {
            comment := row.source.comment.text;
            if begins_with(comment, "//") || begins_with(comment, "/*")
                print_to_builder(builder, " %", comment);
            else
                print_to_builder(builder, " // %", comment);
        }
        if row.role == .ALIGNMENT_ONLY && row.name == "_" && plan.output_name
            print_to_builder(
                builder, " // Force % alignment to match the C/C++ equivalent",
                plan.output_name,
            );
        append(builder, "\n");
        if row.is_private append(builder, concatenate(indent, "#scope_export\n"));
        previous_end_line = end_line;
        has_previous_row = true;
        if !generation.success || builder.failed return false;
    }
    return generation.success && !builder.failed;
}

print_struct :: (
    generation: *Generator_State,
    builder: *String_Builder,
    s: *Struct,
    macro_plan: *Generation_Draft,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
) {
    if (s.decl_flags & .IS_FORWARD_DECLARATION) && !s.declarations.count {
        info := info_of(generation, cast(*Declaration) s);
        source_flags := ifx info && info.has_source_record_flags
            then info.source_record_flags else s.flags;
        print_to_builder(builder, "% :: ", s.output_name);
        print_record_open(builder, (source_flags & .IS_UNION) != 0, s.decl_flags);
        append(builder, "}\n");
        return;
    }
    if !require_c_type_with_records(
        generation, bindings, records, s.type, .TYPE_DECLARATION,
        cast(*Declaration) s,
    ) {
        builder.failed = true;
        return;
    }
    record_plan := prepare_c_record(records, s);
    if !record_plan {
        if generation.success
            report_error(generation, "Bindings_Generator: C record % has no physical layout plan.", s.name);
        builder.failed = true;
        return;
    }
    if !record_plan.layout_valid {
        report_prepared_c_record_failure(generation, builder, record_plan);
        return;
    }
    print_to_builder(builder, "% :: ", record_plan.output_name);
    print_record_open(builder, record_plan.is_union, s.decl_flags);
    append(builder, "\n");
    if !print_prepared_c_record_body(
        generation, builder, record_plan, "    ", bindings, records, macro_plan,
    ) {
        return;
    }
    // Member procedures have no physical storage; emit them after the layout.
    for member: s.declarations {
        if member.kind != .FUNCTION || member.decl_flags & .OMIT_FROM_OUTPUT continue;
        method_text: String_Builder;
        method_text.allocator = generation.allocator;
        defer free_buffers(*method_text);
        print_function(generation, *method_text, cast(*Function) member, macro_plan, bindings, records);
        if !generation.success || method_text.failed { builder.failed = true; return; }
        text := operation_builder_string(generation, *method_text);
        if !text continue;
        append(builder, "\n");
        print_comment(generation, builder, member.comment, "    ");
        lines := split_temporary(text, "\n");
        defer free(lines.data, temp);
        for line: lines if line { append(builder, "    "); append(builder, line); append(builder, "\n"); }
    }
    append(builder, "}\n");
    if !print_prepared_c_bitfield_accessors(
        generation, builder, record_plan, bindings, records, macro_plan,
    ) return;
    if !print_prepared_c_flexible_accessors(
        generation, builder, record_plan, bindings, records, macro_plan,
    ) return;
}

bitfield_byte_expression :: (plan: *Prepared_C_Record, span: C_Bitfield_Span) -> string {
    row := plan.rows[span.row_index];
    field_prefix := ifx plan.uses_packed_inner
        then tprint("fields.%.%", plan.packed_data_name, row.name)
        else tprint("fields.%", row.name);
    if plan.is_union && row.size > 1
        return tprint("%[%]", field_prefix, span.byte_index);
    return field_prefix;
}

print_prepared_c_bitfield_accessors :: (
    generation: *Generator_State,
    builder: *String_Builder,
    plan: *Prepared_C_Record,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
) -> bool {
    if !generation.success || !plan return false;
    owner_name := ifx plan.body_owner_name then plan.body_owner_name else plan.output_name;
    if !owner_name return true;
    for plan.bitfields {
        access := it;
        if access.is_private || !access.source {
            continue;
        }
        if !require_emitted_c_type(
            generation, bindings, records, access.type, .JAI_WRAPPER_VALUE,
            access.source,
        ) {
            builder.failed = true;
            return false;
        }

        append(builder, "\n");
        print_comment(generation, builder, access.source.comment, "");
        if access.width == 1 && !access.is_signed {
            span := plan.bitfield_spans[access.span_start];
            byte := bitfield_byte_expression(plan, span);
            print_to_builder(
                builder,
                "set_% :: (fields: *%, value: bool) {\n",
                access.output_name, owner_name,
            );
            print_to_builder(builder, "    if value % |= cast(u8)(1 << %);\n", byte, span.byte_bit_start);
            print_to_builder(builder, "    else     % &= ~cast(u8)(1 << %);\n", byte, span.byte_bit_start);
            append(builder, "}\n");
            print_to_builder(
                builder, "get_% :: (fields: %) -> bool {\n",
                access.output_name, owner_name,
            );
            print_to_builder(builder, "    return (% & (1 << %)) != 0;\n", byte, span.byte_bit_start);
            append(builder, "}\n");
            continue;
        }

        print_to_builder(
            builder, "set_% :: (fields: *%, value: ",
            access.output_name, owner_name,
        );
        if !print_emitted_c_type_syntax(
            generation, builder, access.type, .JAI_WRAPPER_VALUE, bindings,
            records, access.source, macro_plan, "", false,
        ) return false;
        append(builder, ") {\n");
        for index: access.span_start..access.span_start + access.span_count - 1 {
            span := plan.bitfield_spans[index];
            byte := bitfield_byte_expression(plan, span);
            part_mask := (cast(u64) 1 << cast(u64) span.bit_count) - 1;
            destination_mask := cast(u8)(part_mask << cast(u64) span.byte_bit_start);
            print_to_builder(
                builder,
                "    % = (% & ~cast(u8)(0x%)) | cast(u8)(((cast,no_check(u64) value >> %) & 0x%) << %);\n",
                byte, byte, formatInt(destination_mask, base = 16, digits_per_comma = 0),
                span.field_bit_start, formatInt(part_mask, base = 16, digits_per_comma = 0),
                span.byte_bit_start,
            );
        }
        append(builder, "}\n");

        print_to_builder(
            builder, "get_% :: (fields: %) -> ",
            access.output_name, owner_name,
        );
        if !print_emitted_c_type_syntax(
            generation, builder, access.type, .JAI_WRAPPER_VALUE, bindings,
            records, access.source, macro_plan, "", false,
        ) return false;
        append(builder, " {\n    raw: u64 = 0;\n");
        for index: access.span_start..access.span_start + access.span_count - 1 {
            span := plan.bitfield_spans[index];
            byte := bitfield_byte_expression(plan, span);
            part_mask := (cast(u64) 1 << cast(u64) span.bit_count) - 1;
            print_to_builder(
                builder,
                "    raw |= ((cast(u64) % >> %) & 0x%) << %;\n",
                byte, span.byte_bit_start,
                formatInt(part_mask, base = 16, digits_per_comma = 0),
                span.field_bit_start,
            );
        }
        if access.is_signed && access.width < 64 {
            shift := 64 - access.width;
            append(builder, "    return cast,no_check(");
            if !print_emitted_c_type_syntax(
                generation, builder, access.type, .JAI_WRAPPER_VALUE, bindings,
                records, access.source, macro_plan, "", false,
            ) return false;
            print_to_builder(
                builder, ")(cast,no_check(s64)(raw << %) >> %);\n", shift, shift,
            );
        } else if access.is_signed {
            append(builder, "    return cast,no_check(");
            if !print_emitted_c_type_syntax(
                generation, builder, access.type, .JAI_WRAPPER_VALUE, bindings,
                records, access.source, macro_plan, "", false,
            ) return false;
            append(builder, ")(cast,no_check(s64) raw);\n");
        } else {
            append(builder, "    return cast,no_check(");
            if !print_emitted_c_type_syntax(
                generation, builder, access.type, .JAI_WRAPPER_VALUE, bindings,
                records, access.source, macro_plan, "", false,
            ) return false;
            append(builder, ") raw;\n");
        }
        append(builder, "}\n");
    }
    return generation.success && !builder.failed;
}

print_prepared_c_flexible_accessors :: (
    generation: *Generator_State,
    builder: *String_Builder,
    plan: *Prepared_C_Record,
    bindings: *Current_Bindings,
    records: *Prepared_C_Record_Builder,
    macro_plan: *Generation_Draft,
) -> bool {
    if !generation.success || !plan return false;
    owner_name := ifx plan.body_owner_name then plan.body_owner_name else plan.output_name;
    if !owner_name return true;
    for plan.rows {
        row := it;
        if row.role != .FLEXIBLE_TAIL || row.is_private continue;
        element := emitted_c_flexible_array_element(row.type);
        typed_element := false;
        if element {
            result := classify_emitted_c_type_for_use(
                generation, bindings, records, element, .OBJECT_STORAGE,
                row.source,
            );
            if result.representation == .UNSUPPORTED_REQUIRED {
                report_c_type_failure(generation, .OBJECT_STORAGE, row.source, result);
                builder.failed = true;
                return false;
            }
            typed_element = c_type_has_typed_storage(result.representation);
            if !typed_element && result.representation != .LAYOUT_STORAGE {
                report_prepared_c_record_failure(generation, builder, plan);
                return false;
            }
        }
        field_path := ifx plan.uses_packed_inner
            then tprint("%.%", plan.packed_data_name, row.name)
            else row.name;
        print_to_builder(
            builder, "\nget_%_data :: (fields: *%) -> *",
            row.output_name, owner_name,
        );
        if typed_element {
            if !print_emitted_c_type_syntax(
                generation, builder, element, .OBJECT_STORAGE, bindings,
                records, row.source, macro_plan, "", false,
            ) return false;
        } else {
            append(builder, "u8");
        }
        append(builder, " {\n    return cast(*");
        if typed_element {
            if !print_emitted_c_type_syntax(
                generation, builder, element, .OBJECT_STORAGE, bindings,
                records, row.source, macro_plan, "", false,
            ) return false;
        } else {
            append(builder, "u8");
        }
        print_to_builder(builder, ") *fields.%;\n}\n", field_path);
    }
    return generation.success && !builder.failed;
}

emitted_type_info_is_available :: (
    type: *Emitted_C_Type,
    seen: *[..] *Emitted_C_Type,
) -> bool {
    if !type return false;
    for seen.* if it == type return true;
    array_add(seen, type);
    if type.kind == .POINTER return true;
    if type.kind == .ARRAY
        return emitted_type_info_is_available(type.data.array.element, seen);
    if type.kind == .FUNCTION {
        function := type.data.function;
        if !emitted_type_info_is_available(function.return_type, seen) return false;
        for function.arguments {
            if !emitted_type_info_is_available(it.type, seen) return false;
        }
        return true;
    }
    if type.kind != .NOMINAL return true;
    nominal := type.data.nominal;
    if nominal.kind == .TYPEDEF || nominal.kind == .ENUM
        return emitted_type_info_is_available(nominal.underlying, seen);
    if nominal.kind != .STRUCT return true;
    record := nominal.record;
    if !record || !record.layout_valid || !record.record
        || record.record.decl_flags & .TYPE_INFO_NONE
    {
        return false;
    }
    for record.rows {
        if it.role != .VALUE && it.role != .FLEXIBLE_TAIL continue;
        if !emitted_type_info_is_available(it.type, seen) return false;
    }
    return true;
}

prepared_record_type_info_is_available :: (
    plan: *Prepared_C_Record,
    seen: *[..] *Emitted_C_Type,
) -> bool {
    if !plan || !plan.layout_valid || !plan.record
        || plan.record.decl_flags & .TYPE_INFO_NONE
    {
        return false;
    }
    for plan.rows {
        if it.role != .VALUE && it.role != .FLEXIBLE_TAIL continue;
        if !emitted_type_info_is_available(it.type, seen) return false;
    }
    return true;
}

record_check_type_owner :: (
    generation: *Generator_State,
    record_plan: *Prepared_C_Record,
    macro_plan: *Generation_Draft,
) -> string {
    for generation.generator.global_scope.members {
        owner := record_check_type_owner_in_declaration(generation, it, record_plan, macro_plan);
        if owner return owner;
    }
    return "";
}

record_check_type_owner_in_declaration :: (
    generation: *Generator_State,
    declaration: *Declaration,
    record_plan: *Prepared_C_Record,
    macro_plan: *Generation_Draft,
) -> string {
    if !declaration || !is_printed(generation, declaration, macro_plan) return "";
    if declaration.kind == .NAMESPACE {
        for (cast(*Namespace) declaration).declarations {
            owner := record_check_type_owner_in_declaration(
                generation, it, record_plan, macro_plan,
            );
            if owner return owner;
        }
        return "";
    }
    if declaration.kind == .STRUCT
        && cast(*Struct) declaration == record_plan.record
    {
        if !(declaration.decl_flags & .IS_ANONYMOUS) && record_plan.output_name
            return record_plan.output_name;
        return "";
    }
    if declaration.kind != .TYPEDEF && declaration.kind != .DECLARATION return "";
    if declaration.kind == .DECLARATION
        && generation.generator.options.omit_global_declarations
        && declaration.foreign_name
    {
        return "";
    }
    if !declaration.output_name return "";
    underlying := find_underlying_type(declaration.type);
    if !underlying || !underlying.type_of_struct
        || underlying.type_of_struct != record_plan.record
    {
        return "";
    }
    if declaration.kind == .TYPEDEF return declaration.output_name;
    return format_operation_string(
        generation, "type_of(%)", declaration.output_name,
    );
}

type_info_check_local_name :: (
    generation: *Generator_State,
    purpose: string,
    serial: *s64,
) -> string {
    name := format_operation_string(
        generation, "__bindings_generator_%_%", purpose, serial.*,
    );
    serial.* += 1;
    return name;
}

append_type_info_failure :: (
    builder: *String_Builder,
    valid_name: string,
    failure_name: string,
    message: string,
) {
    print_to_builder(
        builder, "% = false;\n% = \"%\";\n",
        valid_name, failure_name, message,
    );
}

prepared_record_has_type_info_rows :: (plan: *Prepared_C_Record) -> bool {
    if !plan return false;
    rows := ifx plan.uses_packed_inner then plan.packed_inner_rows else plan.rows;
    for rows if it.role != .ALIGNMENT_ONLY && it.name return true;
    return false;
}

append_record_rows_type_info_predicate :: (
    generation: *Generator_State,
    builder: *String_Builder,
    plan: *Prepared_C_Record,
    rows: [] C_Physical_Row,
    info_name: string,
    offset_base: s64,
    valid_name: string,
    failure_name: string,
    serial: *s64,
) -> bool {
    // Named rows can share one walk, even when the descriptor has extra
    // overlays, constants, or members from a surrounding anonymous record.
    named: [..] C_Physical_Row;
    named.allocator = generation.allocator;
    defer array_free(named);
    for rows {
        if it.role == .ALIGNMENT_ONLY || !it.name continue;
        nested := prepared_anonymous_c_record_for_row(it);
        if nested && it.source && it.source.kind == .STRUCT && !nested.body_owner_name continue;
        array_add(*named, it);
    }
    indices := type_info_check_local_name(generation, "member_slots", serial);
    if named.count {
        print_to_builder(builder, "        %: [%]s64;\n", indices, named.count);
        print_to_builder(builder, "        % = __bindings_generator_check_rows(%, .[\n", failure_name, info_name);
        for named {
            print_to_builder(builder, "            .{\"%\", %, %},\n", it.name, offset_base + it.offset, it.size);
        }
        print_to_builder(builder, "        ], %);\n        if % % = false;\n", indices, failure_name, valid_name);
    }
    named_index: s64;
    for rows {
        row := it;
        if row.role == .ALIGNMENT_ONLY continue;
        if !row.name {
            append_type_info_failure(
                builder, valid_name, failure_name,
                "An emitted physical row has no Type_Info name.",
            );
            continue;
        }
        expected_offset := offset_base + row.offset;
        nested_plan := prepared_anonymous_c_record_for_row(row);
        if nested_plan && row.source && row.source.kind == .STRUCT
            && !nested_plan.body_owner_name
        {
            count_name := type_info_check_local_name(
                generation, "anonymous_record_count", serial,
            );
            print_to_builder(builder, "%: s64 = 0;\n", count_name);
            print_to_builder(
                builder,
                "for %.members {\n    if it.flags & .CONSTANT continue;\n    if it.offset_in_bytes == % && it.type.runtime_size == % && it.type.type == .STRUCT {\n",
                info_name, expected_offset, row.size,
            );
            nested_info_name := type_info_check_local_name(
                generation, "anonymous_record_info", serial,
            );
            nested_valid_name := type_info_check_local_name(
                generation, "anonymous_record_valid", serial,
            );
            nested_failure_name := type_info_check_local_name(
                generation, "anonymous_record_failure", serial,
            );
            print_to_builder(
                builder, "        % := cast(*Type_Info_Struct) it.type;\n",
                nested_info_name,
            );
            print_to_builder(builder, "        % := true;\n", nested_valid_name);
            print_to_builder(builder, "        %: string = \"\";\n", nested_failure_name);
            if !append_prepared_record_type_info_predicate(
                generation, builder, nested_plan, nested_info_name, 0,
                nested_valid_name, nested_failure_name, serial,
            ) {
                return false;
            }
            print_to_builder(
                builder, "        if % % += 1;\n",
                nested_valid_name, count_name,
            );
            append(builder, "    }\n}\n");
            print_to_builder(builder, "if % == 0 {\n", count_name);
            if prepared_record_has_type_info_rows(nested_plan) {
                flattened_valid_name := type_info_check_local_name(
                    generation, "flattened_record_valid", serial,
                );
                flattened_failure_name := type_info_check_local_name(
                    generation, "flattened_record_failure", serial,
                );
                print_to_builder(builder, "    % := true;\n", flattened_valid_name);
                print_to_builder(builder, "    %: string = \"\";\n", flattened_failure_name);
                if !append_prepared_record_type_info_predicate(
                    generation, builder, nested_plan, info_name, expected_offset,
                    flattened_valid_name, flattened_failure_name, serial,
                ) {
                    return false;
                }
                print_to_builder(
                    builder,
                    "    if !% {\n        % = false;\n        % = %;\n    }\n",
                    flattened_valid_name, valid_name, failure_name,
                    flattened_failure_name,
                );
            } else {
                append_type_info_failure(
                    builder, valid_name, failure_name,
                    tprint("Anonymous member at offset % has no reflected layout path.", expected_offset),
                );
            }
            append(builder, "}\n");
            continue;
        }

        index := named_index;
        named_index += 1;
        if nested_plan {
            nested_info_name := type_info_check_local_name(
                generation, "nested_record_info", serial,
            );
            nested_valid_name := type_info_check_local_name(
                generation, "nested_record_valid", serial,
            );
            nested_failure_name := type_info_check_local_name(
                generation, "nested_record_failure", serial,
            );
            print_to_builder(builder, "        if % {\n", valid_name);
            print_to_builder(builder, "            % := cast(*Type_Info_Struct) %.members[%[%]].type;\n",
                             nested_info_name, info_name, indices, index);
            print_to_builder(builder, "            if %.type != .STRUCT {\n", nested_info_name);
            append_type_info_failure(builder, valid_name, failure_name,
                tprint("% is not a reflected struct.", row.name));
            append(builder, "            } else {\n");
            print_to_builder(builder, "            % := true;\n", nested_valid_name);
            print_to_builder(builder, "            %: string = \"\";\n", nested_failure_name);
            if !append_prepared_record_type_info_predicate(
                generation, builder, nested_plan, nested_info_name, 0,
                nested_valid_name, nested_failure_name, serial,
            ) {
                return false;
            }
            print_to_builder(
                builder,
                "            if !% {\n                % = false;\n                % = %;\n            }\n        }\n",
                nested_valid_name, valid_name, failure_name, nested_failure_name,
            );
            append(builder, "        }\n");
        }
    }
    return generation.success && !builder.failed;
}

append_prepared_record_type_info_predicate :: (
    generation: *Generator_State,
    builder: *String_Builder,
    plan: *Prepared_C_Record,
    info_name: string,
    offset_base: s64,
    valid_name: string,
    failure_name: string,
    serial: *s64,
) -> bool {
    if !plan || !plan.layout_valid {
        append_type_info_failure(
            builder, valid_name, failure_name,
            "An emitted nested record has no valid physical plan.",
        );
        return generation.success;
    }
    if !plan.uses_packed_inner
        return append_record_rows_type_info_predicate(
            generation, builder, plan, plan.rows, info_name, offset_base,
            valid_name, failure_name, serial,
        );

    data_count_name := type_info_check_local_name(
        generation, "packed_data_count", serial,
    );
    print_to_builder(builder, "%: s64 = 0;\n", data_count_name);
    print_to_builder(
        builder, "for %.members {\n    if it.flags & .CONSTANT continue;\n    if it.name == \"%\" {\n",
        info_name, plan.packed_data_name,
    );
    print_to_builder(builder, "        % += 1;\n", data_count_name);
    print_to_builder(
        builder,
        "        if it.offset_in_bytes != % || it.type.runtime_size != % || it.type.type != .STRUCT {\n",
        offset_base, plan.size,
    );
    append(builder, "            ");
    append_type_info_failure(
        builder, valid_name, failure_name,
        tprint("% has an unexpected packed data member.", plan.output_name),
    );
    append(builder, "        } else {\n");
    inner_info_name := type_info_check_local_name(
        generation, "packed_inner_info", serial,
    );
    inner_valid_name := type_info_check_local_name(
        generation, "packed_inner_valid", serial,
    );
    inner_failure_name := type_info_check_local_name(
        generation, "packed_inner_failure", serial,
    );
    print_to_builder(
        builder, "            % := cast(*Type_Info_Struct) it.type;\n",
        inner_info_name,
    );
    print_to_builder(builder, "            % := true;\n", inner_valid_name);
    print_to_builder(builder, "            %: string = \"\";\n", inner_failure_name);
    print_to_builder(builder, "            if %.alignment != 1 {\n", inner_info_name);
    append(builder, "                ");
    append_type_info_failure(
        builder, inner_valid_name, inner_failure_name,
        tprint("% packed inner type has unexpected alignment.", plan.output_name),
    );
    append(builder, "            } else {\n");
    if !append_record_rows_type_info_predicate(
        generation, builder, plan, plan.packed_inner_rows, inner_info_name,
        0, inner_valid_name, inner_failure_name, serial,
    ) {
        return false;
    }
    append(builder, "            }\n");
    print_to_builder(
        builder,
        "            if !% {\n                % = false;\n                % = %;\n            }\n        }\n    }\n}\n",
        inner_valid_name, valid_name, failure_name, inner_failure_name,
    );
    print_to_builder(builder, "if % != 1 {\n", data_count_name);
    append(builder, "    ");
    append_type_info_failure(
        builder, valid_name, failure_name,
        tprint("% has no unique packed data member.", plan.output_name),
    );
    append(builder, "}\n");

    view_count_name := type_info_check_local_name(
        generation, "packed_view_count", serial,
    );
    print_to_builder(builder, "%: s64 = 0;\n", view_count_name);
    print_to_builder(
        builder, "for %.members {\n    if it.flags & .CONSTANT continue;\n    if it.name == \"%\" {\n",
        info_name, plan.packed_view_name,
    );
    print_to_builder(builder, "        % += 1;\n", view_count_name);
    print_to_builder(
        builder,
        "        if it.offset_in_bytes != % || it.type.runtime_size != % || !(it.flags & Type_Info_Struct_Member.Flags.OVERLAY) {\n",
        offset_base, plan.size,
    );
    append(builder, "            ");
    append_type_info_failure(
        builder, valid_name, failure_name,
        tprint("% has an unexpected packed overlay.", plan.output_name),
    );
    append(builder, "        }\n    }\n}\n");
    print_to_builder(builder, "if % != 1 {\n", view_count_name);
    append(builder, "    ");
    append_type_info_failure(
        builder, valid_name, failure_name,
        tprint("% has no unique packed overlay.", plan.output_name),
    );
    append(builder, "}\n");
    return generation.success && !builder.failed;
}

// Compile-time checks that every generated struct has the C layout.
// These checks follow the same physical rows used by the emitted definitions.
print_struct_checks :: (
    generation: *Generator_State,
    builder: *String_Builder,
    macro_plan: *Generation_Draft,
    records: *Prepared_C_Record_Builder,
) -> bool {
    first := true;
    local_serial: s64;
    seen_types: [..] *Emitted_C_Type;
    seen_types.allocator = generation.allocator;
    defer array_free(seen_types);
    for records.records_in_order {
        record_plan := it;
        if !record_plan || !record_plan.record || !record_plan.layout_valid
            || !record_plan.size
            || record_plan.record.decl_flags & .IS_FORWARD_DECLARATION
        {
            continue;
        }
        owner_type := ifx record_plan.body_owner_name
            then record_plan.body_owner_name
            else ifx !(record_plan.record.decl_flags & .IS_ANONYMOUS)
            && record_plan.output_name
            && is_printed(generation, cast(*Declaration) record_plan.record, macro_plan)
            then record_plan.output_name
            else record_check_type_owner(generation, record_plan, macro_plan);
        if !owner_type continue;
        if !first append(builder, "\n");
        first = false;
        append(builder, "    {\n");
        print_to_builder(builder, "        __bindings_generator_check_dimension(size_of(%), %, \"% has size ", owner_type, record_plan.size, owner_type);
        append(builder, "%");
        print_to_builder(builder, " instead of %\");\n", record_plan.size);
        print_to_builder(builder, "        __bindings_generator_check_dimension(align_of(%), %, \"% has alignment ", owner_type, record_plan.alignment, owner_type);
        append(builder, "%");
        print_to_builder(builder, " instead of %\");\n", record_plan.alignment);

        seen_types.count = 0;
        if !prepared_record_type_info_is_available(record_plan, *seen_types) {
            if record_plan.record.decl_flags & .TYPE_INFO_NONE {
                print_to_builder(
                    builder,
                    "        // Type_Info member checks omitted for % because #type_info_none hides members; size and alignment remain checked.\n",
                    owner_type,
                );
            } else {
                print_to_builder(
                    builder,
                    "        // Type_Info member checks omitted for % because an emitted member type suppresses reflection; size and alignment remain checked.\n",
                    owner_type,
                );
            }
        } else {
            info_name := type_info_check_local_name(
                generation, "record_info", *local_serial,
            );
            valid_name := type_info_check_local_name(
                generation, "record_layout_valid", *local_serial,
            );
            failure_name := type_info_check_local_name(
                generation, "record_layout_failure", *local_serial,
            );
            print_to_builder(
                builder, "        % := cast(*Type_Info_Struct) type_info(%);\n",
                info_name, owner_type,
            );
            print_to_builder(builder, "        % := true;\n", valid_name);
            print_to_builder(builder, "        %: string = \"\";\n", failure_name);
            if !append_prepared_record_type_info_predicate(
                generation, builder, record_plan, info_name, 0,
                valid_name, failure_name, *local_serial,
            ) {
                return false;
            }
            print_to_builder(
                builder, "        __bindings_generator_check_layout(%, %);\n", valid_name, failure_name,
            );
        }
        append(builder, "    }\n");
        if !generation.success || builder.failed return false;
    }
    return generation.success && !builder.failed;
}
