#scope_export;

#import "Basic";
Compiler :: #import "Compiler";

// Return false without modifying builder when a node has no printable shape.
print_expression :: (builder: *String_Builder, node: *Compiler.Code_Node) -> bool {
    if node == null return false;
    scratch: String_Builder;
    defer free_buffers(*scratch);
    if !print_expression_into(*scratch, node) || scratch.failed return false;
    append(builder, *scratch);
    return !builder.failed;
}

#scope_module;
using Compiler;

append_unsigned :: (builder: *String_Builder, value: u64) {
    if value == 0 {
        append(builder, "0");
        return;
    }

    buffer: [20] u8;
    cursor := buffer.count;
    remaining := value;
    while remaining {
        cursor -= 1;
        buffer[cursor] = cast(u8) (#char "0" + remaining % 10);
        remaining /= 10;
    }
    append(builder, buffer.data + cursor, buffer.count - cursor);
}

append_signed :: (builder: *String_Builder, value: s64) {
    if value < 0 {
        append(builder, "-");
        magnitude := cast(u64) (-(value + 1)) + 1;
        append_unsigned(builder, magnitude);
    } else {
        append_unsigned(builder, cast(u64) value);
    }
}

append_hex_byte :: (builder: *String_Builder, byte: u8) {
    digits := "0123456789abcdef";
    append(builder, "\\x");
    append(builder, digits[byte >> 4]);
    append(builder, digits[byte & 0xf]);
}

append_quoted :: (builder: *String_Builder, value: string, quote: u8) {
    append(builder, quote);
    for byte: value {
        if byte == quote {
            append(builder, "\\");
            append(builder, byte);
        } else if byte == #char "\\" {
            append(builder, "\\\\");
        } else if byte == #char "\n" {
            append(builder, "\\n");
        } else if byte == #char "\r" {
            append(builder, "\\r");
        } else if byte == #char "\t" {
            append(builder, "\\t");
        } else if byte < 32 || byte >= 127 {
            append_hex_byte(builder, byte);
        } else {
            append(builder, byte);
        }
    }
    append(builder, quote);
}

print_expression_into :: (builder: *String_Builder, node: *Compiler.Code_Node) -> bool {
    if node == null return false;
    parenthesized := node.node_flags & .IS_PARENTHESIZED;
    if parenthesized append(builder, "(");
    if !print_node_contents(builder, node) return false;
    if parenthesized append(builder, ")");
    return true;
}

print_identifier :: (builder: *String_Builder, ident: *Compiler.Code_Ident) -> bool {
    if ident == null || ident.node.kind != .IDENT return false;
    append(builder, ident.name);
    return true;
}

print_type_instantiation :: (builder: *String_Builder, type_inst: *Compiler.Code_Type_Instantiation) -> bool {
    if type_inst == null return false;
    if type_inst.inst_flags & .VARARGS append(builder, "..");
    if type_inst.inst_flags & .TYPE_DIRECTIVE {
        append(builder, "#type");
        if type_inst.inst_flags & .TYPE_DIRECTIVE_DISTINCT append(builder, ",distinct");
        if type_inst.inst_flags & .TYPE_DIRECTIVE_ISA append(builder, ",isa");
        append(builder, " ");
        return print_expression_into(builder, type_inst.type_directive_target);
    }
    if type_inst.type_directive_target != null
        || type_inst.inst_flags & (.TYPE_DIRECTIVE_DISTINCT | .TYPE_DIRECTIVE_ISA)
    {
        return false;
    }
    if type_inst.type_valued_expression != null {
        return print_expression_into(builder, type_inst.type_valued_expression);
    }
    if type_inst.pointer_to != null {
        append(builder, "*");
        return print_expression_into(builder, type_inst.pointer_to);
    }
    if type_inst.array_element_type != null {
        append(builder, "[");
        if type_inst.inst_flags & .RESIZABLE {
            append(builder, "..");
        } else if type_inst.array_dimension != null {
            if !print_expression_into(builder, type_inst.array_dimension) return false;
        } else if !(type_inst.inst_flags & .ARRAY_VIEW) {
            return false;
        }
        append(builder, "] ");
        return print_expression_into(builder, type_inst.array_element_type);
    }
    return false;
}

print_declaration :: (builder: *String_Builder, declaration: *Compiler.Code_Declaration) -> bool {
    if declaration == null || declaration.name.count == 0 return false;
    if declaration.flags & .IS_MARKED_AS_AS append(builder, "#as ");
    append(builder, declaration.name);
    if declaration.flags & .IS_CONSTANT {
        // A named aggregate has its value in type_inst. With a separate
        // initializer, type_inst instead describes a typed constant.
        if declaration.type_inst != null && declaration.expression != null {
            append(builder, ": ");
            if !print_type_instantiation(builder, declaration.type_inst) return false;
            append(builder, " : ");
        } else {
            append(builder, " :: ");
        }
        if declaration.expression == null return print_type_instantiation(builder, declaration.type_inst);
        if declaration.expression.kind == .PROCEDURE_HEADER {
            return print_procedure_header(
                builder,
                cast(*Compiler.Code_Procedure_Header) declaration.expression,
                false,
            );
        }
        return print_expression_into(builder, declaration.expression);
    }

    if declaration.type_inst != null {
        append(builder, ": ");
        if !print_type_instantiation(builder, declaration.type_inst) return false;
        if declaration.expression != null {
            append(builder, " = ");
            return print_expression_into(builder, declaration.expression);
        }
        return true;
    }
    if declaration.expression == null {
        return false;
    }
    append(builder, " := ");
    return print_expression_into(builder, declaration.expression);
}

print_formal :: (builder: *String_Builder, formal: *Compiler.Code_Declaration) -> bool {
    if formal == null return false;
    if formal.name.count > 0 {
        append(builder, formal.name);
        if formal.type_inst != null {
            append(builder, ": ");
            if !print_type_instantiation(builder, formal.type_inst) return false;
        }
    } else if formal.type_inst != null {
        if !print_type_instantiation(builder, formal.type_inst) return false;
    } else {
        return false;
    }
    if formal.expression != null {
        if formal.type_inst == null append(builder, " := ");
        else append(builder, " = ");
        if !print_expression_into(builder, formal.expression) return false;
    }
    return true;
}

print_formals :: (builder: *String_Builder, formals: [] *Compiler.Code_Declaration) -> bool {
    for formal, index: formals {
        if index > 0 append(builder, ", ");
        if !print_formal(builder, formal) return false;
    }
    return true;
}

print_code_declarations :: (builder: *String_Builder, declarations: [] *Compiler.Code_Node) -> bool {
    for declaration, index: declarations {
        if index > 0 append(builder, ", ");
        if declaration.kind != .DECLARATION
            || !print_formal(builder, cast(*Code_Declaration) declaration)
        {
            return false;
        }
    }
    return true;
}

print_procedure_header :: (
    builder: *String_Builder,
    header: *Compiler.Code_Procedure_Header,
    include_name: bool,
) -> bool {
    if header == null return false;
    if include_name && header.name.count > 0 {
        append(builder, header.name);
        append(builder, " :: ");
    }
    append(builder, "(");
    if !print_formals(builder, header.arguments) return false;
    append(builder, ")");
    if header.returns.count == 1 {
        append(builder, " -> ");
        if !print_formal(builder, header.returns[0]) return false;
    } else if header.returns.count > 1 {
        append(builder, " -> (");
        if !print_formals(builder, header.returns) return false;
        append(builder, ")");
    }
    if header.procedure_flags & .IS_C_CALL || header.procedure_flags & .C_CALL {
        append(builder, " #c_call");
    }
    if header.procedure_flags & .HAS_NO_CONTEXT {
        append(builder, " #no_context");
    }
    if header.procedure_flags & .IS_SYMMETRIC {
        append(builder, " #symmetric");
    }
    if header.procedure_flags & .ELSEWHERE {
        append(builder, " #elsewhere");
    }
    if header.constants_block != null {
        append(builder, " #constants ");
        if !print_block(builder, header.constants_block) return false;
    }
    for directive: header.modify_directives {
        append(builder, " ");
        if !print_expression_into(builder, directive) return false;
    }
    if header.body_or_null != null {
        block := header.body_or_null.block;
        if block == null return false;
        if header.procedure_flags & .QUICK {
            append(builder, " =>");
            if block.members.count == 0 && block.statements.count == 1 {
                statement := block.statements[0];
                if statement == null return false;
                if statement.kind == .RETURN {
                    result := cast(*Code_Return) statement;
                    if result.return_flags & .AUTO_INSERTED_FOR_QUICK_LAMBDA
                        && result.arguments_unsorted.count == 1 && result.arguments_unsorted[0].name == null {
                        append(builder, " ");
                        return print_expression_into(builder, result.arguments_unsorted[0].expression);
                    }
                }
            }
        }
        append(builder, " ");
        if !print_block(builder, block) return false;
    }
    return true;
}

member_precedes_statement :: (member: *Compiler.Code_Node, statement: *Compiler.Code_Node) -> bool {
    if member.location.l0 != statement.location.l0 return member.location.l0 < statement.location.l0;
    if member.location.c0 != statement.location.c0 return member.location.c0 < statement.location.c0;
    return true;
}

print_block_inner :: (
    builder: *String_Builder,
    block: *Compiler.Code_Block,
    marked_as_fallthrough: bool = false,
) -> bool {
    if block == null return false;
    member_count := block.members.count;
    statement_count := block.statements.count;
    if marked_as_fallthrough && statement_count > 0
        && block.statements[statement_count - 1].kind == .DIRECTIVE_THROUGH {
        statement_count -= 1;
    }
    item_count := member_count + statement_count;
    append(builder, "{");
    if item_count > 0 || marked_as_fallthrough append(builder, " ");
    member_index := 0;
    statement_index := 0;
    printed := 0;
    while member_index < member_count || statement_index < statement_count {
        print_member := statement_index >= statement_count;
        if member_index < member_count && statement_index < statement_count {
            print_member = member_precedes_statement(
                block.members[member_index],
                block.statements[statement_index],
            );
        }
        if printed > 0 append(builder, " ");
        if print_member {
            if !print_statement(builder, block.members[member_index]) return false;
            member_index += 1;
        } else {
            if !print_statement(builder, block.statements[statement_index]) return false;
            statement_index += 1;
        }
        printed += 1;
    }
    if marked_as_fallthrough {
        if printed > 0 append(builder, " ");
        append(builder, "#through;");
    }
    if printed > 0 || marked_as_fallthrough append(builder, " ");
    append(builder, "}");
    return true;
}

print_block :: (builder: *String_Builder, block: *Compiler.Code_Block) -> bool {
    return print_block_inner(builder, block);
}

print_block_value :: (builder: *String_Builder, block: *Compiler.Code_Block) -> bool {
    if block == null return false;
    if block.members.count == 0 && block.statements.count == 1 {
        statement := block.statements[0];
        if statement.kind != .RETURN && statement.kind != .IF && statement.kind != .WHILE
            && statement.kind != .FOR && statement.kind != .CASE && statement.kind != .DEFER {
            return print_expression_into(builder, statement);
        }
    }
    return print_block(builder, block);
}

print_conditional_value :: (builder: *String_Builder, value: *Compiler.Code_Node) -> bool {
    if value == null return false;
    if value.kind == .BLOCK {
        return print_block_value(builder, cast(*Compiler.Code_Block) value);
    }
    return print_expression_into(builder, value);
}

print_if :: (builder: *String_Builder, conditional: *Compiler.Code_If) -> bool {
    if conditional.condition == null || conditional.then_block == null return false;
    if conditional.if_flags & .IS_IFX {
        append(
            builder,
            ifx conditional.if_flags & .IS_STATIC then "#ifx " else "ifx ",
        );
        if !print_expression_into(builder, conditional.condition) return false;
        append(builder, " then ");
        if !print_conditional_value(builder, conditional.then_block) return false;
        if conditional.else_block != null {
            append(builder, " else ");
            if !print_conditional_value(builder, conditional.else_block) return false;
        }
        return true;
    }

    append(
        builder,
        ifx conditional.if_flags & .IS_STATIC then "#if " else "if ",
    );
    if !print_expression_into(builder, conditional.condition) return false;
    if conditional.if_flags & .IS_SWITCH_STATEMENT {
        append(builder, " == ");
    } else {
        append(builder, " ");
    }
    if conditional.then_block.kind != .BLOCK return false;
    if !print_block(builder, cast(*Compiler.Code_Block) conditional.then_block) return false;
    if conditional.else_block != null {
        append(builder, " else ");
        if conditional.else_block.kind != .BLOCK return false;
        if !print_block(builder, cast(*Compiler.Code_Block) conditional.else_block) return false;
    }
    return true;
}

print_for :: (builder: *String_Builder, loop: *Compiler.Code_For) -> bool {
    append(builder, "for ");
    if loop.for_flags & .POINTER append(builder, "* ");
    if loop.for_flags & .REVERSE append(builder, "< ");
    if loop.ident_decl != null {
        append(builder, loop.ident_decl.name);
        if loop.index_decl != null {
            append(builder, ", ");
            append(builder, loop.index_decl.name);
        }
        append(builder, ": ");
    } else if loop.index_decl != null {
        append(builder, ", ");
        append(builder, loop.index_decl.name);
        append(builder, ": ");
    }
    if loop.iteration_expression == null return false;
    if !print_expression_into(builder, loop.iteration_expression) return false;
    if loop.iteration_expression_right != null {
        append(builder, "..");
        if !print_expression_into(builder, loop.iteration_expression_right) return false;
    }
    if loop.block == null return false;
    append(builder, " ");
    return print_block(builder, loop.block);
}

print_case :: (builder: *String_Builder, branch: *Compiler.Code_Case) -> bool {
    append(builder, "case");
    if branch.condition != null {
        append(builder, " ");
        if !print_expression_into(builder, branch.condition) return false;
    }
    append(builder, ";");
    if branch.then_block == null return false;
    append(builder, " ");
    return print_block_inner(builder, branch.then_block, branch.marked_as_fallthrough);
}

print_struct :: (builder: *String_Builder, structure: *Compiler.Code_Struct) -> bool {
    if structure == null || structure.block == null return false;
    append(builder, ifx structure.flags & .UNION then "union" else "struct");
    if structure.arguments_block != null {
        append(builder, "(");
        if !print_code_declarations(builder, structure.arguments_block.members) return false;
        append(builder, ")");
    }
    if structure.constants_block != null {
        append(builder, " #constants ");
        if !print_block(builder, structure.constants_block) return false;
    }
    for directive: structure.modify_directives {
        append(builder, " ");
        if !print_expression_into(builder, directive) return false;
    }
    append(builder, " ");
    return print_block(builder, structure.block);
}

print_enum :: (builder: *String_Builder, enumeration: *Compiler.Code_Enum) -> bool {
    if enumeration == null || enumeration.block == null return false;
    append(builder, ifx enumeration.flags & .FLAGS then "enum_flags" else "enum");
    if enumeration.internal_type_inst != null {
        append(builder, " ");
        if !print_type_instantiation(builder, enumeration.internal_type_inst) return false;
    }
    append(builder, " ");
    return print_block(builder, enumeration.block);
}

print_return :: (builder: *String_Builder, statement: *Compiler.Code_Return) -> bool {
    append(builder, "return");
    for argument, index: statement.arguments_unsorted {
        if index == 0 append(builder, " "); else append(builder, ", ");
        if argument.name != null {
            if !print_expression_into(builder, cast(*Code_Node) argument.name) return false;
            append(builder, " = ");
        }
        if !print_expression_into(builder, argument.expression) return false;
    }
    return true;
}

print_directive :: (builder: *String_Builder, node: *Compiler.Code_Node) -> bool {
    if node.kind == {
        case .DIRECTIVE_CODE;
            code := cast(*Code_Directive_Code) node;
            if code.code_flags & .NULL {
                append(builder, "#code,null");
                return true;
            }
            append(builder, "#code ");
            return print_expression_into(builder, code.expression);

        case .DIRECTIVE_RUN;
            run := cast(*Code_Directive_Run) node;
            append(builder, "#run ");
            return print_expression_into(builder, cast(*Code_Node) run.procedure);

        case .DIRECTIVE_INSERT;
            insert := cast(*Code_Directive_Insert) node;
            append(builder, "#insert ");
            if insert.expression != null return print_expression_into(builder, insert.expression);
            return print_expression_into(builder, insert.expansion);

        case .DIRECTIVE_MODIFY;
            modify := cast(*Code_Directive_Modify) node;
            append(builder, "#modify ");
            return print_block(builder, cast(*Compiler.Code_Block) modify.block);

        case .DIRECTIVE_LOCATION;
            location := cast(*Code_Directive_Location) node;
            if location.is_caller_location {
                append(builder, "#caller_location");
                return true;
            }
            append(builder, "#location");
            if location.expression != null {
                append(builder, " ");
                return print_expression_into(builder, location.expression);
            }
            return true;

        case .DIRECTIVE_BAKE;
            bake := cast(*Code_Directive_Bake) node;
            if bake.bake_type == .DYNAMIC_SPECIALIZE return false;
            append(builder, ifx bake.bake_type == .PARAMETER_VALUE_BAKE then "#bake_arguments " else "#bake_constants ");
            return print_expression_into(builder, cast(*Code_Node) bake.procedure_call);

        case .DIRECTIVE_PROCEDURE_NAME;
            procedure_name := cast(*Code_Directive_Procedure_Name) node;
            append(builder, "#procedure_name");
            if procedure_name.argument != null {
                append(builder, " ");
                return print_expression_into(builder, procedure_name.argument);
            }
            return true;

        case .DIRECTIVE_POKE_NAME;
            poke_name := cast(*Code_Directive_Poke_Name) node;
            if !poke_name.name || !poke_name.module_struct return false;
            append(builder, "#poke_name ");
            if !print_expression_into(builder, cast(*Code_Node) poke_name.module_struct) return false;
            append(builder, " "); append(builder, poke_name.name); return true;

        case .DIRECTIVE_OVERLAY;
            overlay := cast(*Code_Directive_Overlay) node;
            append(builder, "#overlay(");
            if !print_expression_into(builder, overlay.target_expression) return false;
            append(builder, ") ");
            return print_expression_into(builder, overlay.declaration_or_using);

        case .DIRECTIVE_EXISTS;
            exists := cast(*Code_Directive_Exists) node;
            append(builder, "#exists(");
            if !print_expression_into(builder, exists.query_expression) return false;
            if exists.sync_expression != null {
                append(builder, ", ");
                if !print_expression_into(builder, exists.sync_expression) return false;
            }
            append(builder, ")");
            return true;

        case .DIRECTIVE_BYTES;
            bytes := cast(*Code_Directive_Bytes) node;
            append(builder, "#bytes ");
            expression := bytes.expression;
            return print_expression_into(builder, expression);

        case .DIRECTIVE_MODULE_PARAMETERS;
            parameters := cast(*Code_Directive_Module_Parameters) node;
            append(builder, "#module_parameters");
            if !print_procedure_header(builder, parameters.module_parameters, false) return false;
            if parameters.program_parameters != null {
                if !print_procedure_header(builder, parameters.program_parameters, false) return false;
            }
            if parameters.common_code != null {
                append(builder, " ");
                if !print_block(builder, parameters.common_code) return false;
            }
            return true;

        case .DIRECTIVE_ADD_CONTEXT;
            add_context := cast(*Code_Directive_Add_Context) node;
            append(builder, "#add_context ");
            return print_expression_into(builder, add_context.expression);
    }
    return false;
}

print_node_contents :: (builder: *String_Builder, node: *Compiler.Code_Node) -> bool {
    if node.kind == {
        case .IDENT;
            return print_identifier(builder, cast(*Code_Ident) node);

        case .DECLARATION;
            return print_declaration(builder, cast(*Code_Declaration) node);

        case .PROCEDURE_HEADER;
            return print_procedure_header(builder, cast(*Code_Procedure_Header) node, true);

        case .PROCEDURE_BODY;
            body := cast(*Code_Procedure_Body) node;
            return print_block(builder, body.block);

        case .STRUCT;
            return print_struct(builder, cast(*Code_Struct) node);

        case .ENUM;
            return print_enum(builder, cast(*Code_Enum) node);

        case .BLOCK;
            return print_block(builder, cast(*Code_Block) node);

        case .IF;
            return print_if(builder, cast(*Code_If) node);

        case .CASE;
            return print_case(builder, cast(*Code_Case) node);

        case .WHILE;
            loop := cast(*Code_While) node;
            if loop.condition == null || loop.block == null return false;
            append(builder, "while ");
            if !print_expression_into(builder, loop.condition) return false;
            append(builder, " ");
            return print_block(builder, loop.block);

        case .FOR;
            return print_for(builder, cast(*Code_For) node);

        case .RETURN;
            return print_return(builder, cast(*Code_Return) node);

        case .LOOP_CONTROL;
            loop_control := cast(*Code_Loop_Control) node;
            if loop_control.control_type == .BREAK {
                append(builder, "break");
            } else if loop_control.control_type == .CONTINUE {
                append(builder, "continue");
            } else if loop_control.control_type == .REMOVE {
                append(builder, "remove");
            } else {
                return false;
            }
            if loop_control.target_ident != null {
                append(builder, " ");
                if !print_identifier(builder, loop_control.target_ident) return false;
            }
            return true;

        case .DEFER;
            defer_node := cast(*Code_Defer) node;
            if defer_node.block == null return false;
            append(builder, "defer ");
            return print_block(builder, defer_node.block);

        case .USING;
            using_node := cast(*Code_Using) node;
            if using_node.expression == null return false;
            append(builder, "using ");
            return print_expression_into(builder, using_node.expression);

        case .PUSH_CONTEXT;
            push := cast(*Code_Push_Context) node;
            append(builder, "push_context");
            if push.block == null append(builder, ",defer_pop");
            if push.to_push != null {
                append(builder, " ");
                if !print_expression_into(builder, push.to_push) return false;
            }
            if push.block == null return true;
            append(builder, " ");
            return print_block(builder, push.block);

        case .LITERAL;
            literal := cast(*Code_Literal) node;
            if literal.value_type == .STRUCT {
                info := literal.values.struct_literal_info;
                if info.type_expression != null {
                    if !print_type_instantiation(builder, info.type_expression) return false;
                }
                append(builder, ".{");
                for argument, index: info.arguments {
                    if index > 0 append(builder, ", ");
                    if !print_expression_into(builder, argument) return false;
                }
                append(builder, "}");
                return true;
            }
            if literal.value_type == .ARRAY {
                info := literal.values.array_literal_info;
                if info.element_type != null {
                    if !print_type_instantiation(builder, info.element_type) return false;
                }
                append(builder, ".[");
                for element, index: info.array_members {
                    if index > 0 append(builder, ", ");
                    if !print_expression_into(builder, element) return false;
                }
                append(builder, "]");
                return true;
            }
            if literal.value_type == .NUMBER {
                if literal.value_flags & .FLOAT {
                    append(builder, tprint("%", literal.values._float64));
                } else if literal.value_flags & .MINUS_SIGN {
                    append_signed(builder, literal.values._s64);
                } else {
                    append_unsigned(builder, literal.values._u64);
                }
                return true;
            }
            if literal.value_type == .BOOLEAN {
                append(builder, ifx literal.values._s64 != 0 then "true" else "false");
                return true;
            }
            if literal.value_type == .STRING {
                append_quoted(builder, literal.values._string, #char "\"");
                return true;
            }
            if literal.value_type == .CHARACTER {
                append_quoted(builder, literal.values._string, #char "'");
                return true;
            }
            if literal.value_type == .POINTER && literal.values._s64 == 0 {
                append(builder, "null");
                return true;
            }
            return false;

        case .TYPE_INSTANTIATION;
            return print_type_instantiation(builder, cast(*Code_Type_Instantiation) node);

        case .EXPRESSION_QUERY;
            query := cast(*Code_Expression_Query) node;
            if query.query_kind == {
                case .TYPE_OF; append(builder, "type_of(");
                case .IS_CONSTANT; append(builder, "is_constant(");
                case .CODE_OF; append(builder, "code_of(");
                case; return false;
            }
            if !print_expression_into(builder, query.expression_to_query) return false;
            append(builder, ")");
            return true;

        case .TYPE_QUERY;
            query := cast(*Code_Type_Query) node;
            if query.query_kind == {
                case .SIZE_OF; append(builder, "size_of(");
                case .TYPE_INFO; append(builder, "type_info(");
                case .INITIALIZER_OF; append(builder, "initializer_of(");
                case; return false;
            }
            if !print_type_instantiation(builder, query.type_to_query) return false;
            append(builder, ")");
            return true;

        case .CAST;
            cast_node := cast(*Code_Cast) node;
            if cast_node.target_type == null || cast_node.expression == null return false;
            append(builder, "cast(");
            if !print_type_instantiation(builder, cast_node.target_type) return false;
            append(builder, ") ");
            return print_expression_into(builder, cast_node.expression);

        case .BINARY_OPERATOR;
            binary := cast(*Code_Binary_Operator) node;
            if binary.operator_type == .ARRAY_SUBSCRIPT {
                if !print_expression_into(builder, binary.left) return false;
                append(builder, "[");
                if !print_expression_into(builder, binary.right) return false;
                append(builder, "]");
                return true;
            }
            if binary.operator_type == #char "." {
                if !print_expression_into(builder, binary.left) return false;
                append(builder, ".");
                return print_expression_into(builder, binary.right);
            }
            // Explicit grouping is already emitted by print_expression_into.
            wrap := !(node.node_flags & .IS_PARENTHESIZED);
            if wrap append(builder, "(");
            if !print_expression_into(builder, binary.left) return false;
            append(builder, " ");
            append(builder, Compiler.operator_to_string(binary.operator_type));
            append(builder, " ");
            if !print_expression_into(builder, binary.right) return false;
            if wrap append(builder, ")");
            return true;

        case .UNARY_OPERATOR;
            unary := cast(*Code_Unary_Operator) node;
            if unary.operator_type == .POSTFIX_DEREFERENCE {
                if !print_expression_into(builder, unary.subexpression) return false;
                append(builder, ".*"); return true;
            }
            append(builder, Compiler.operator_to_string(unary.operator_type));
            return print_expression_into(builder, unary.subexpression);

        case .EXTRACT;
            // EXTRACT is a semantic result selection, not a written subscript.
            return false;

        case .COMMA_SEPARATED_ARGUMENTS;
            aggregate := cast(*Code_Comma_Separated_Arguments) node;
            append(builder, ".{");
            for argument, index: aggregate.arguments {
                if index > 0 append(builder, ", ");
                if !print_expression_into(builder, argument.node) return false;
            }
            append(builder, "}");
            return true;

        case .PROCEDURE_CALL;
            call := cast(*Code_Procedure_Call) node;
            if !print_expression_into(builder, call.procedure_expression) return false;
            append(builder, "(");
            for argument, index: call.arguments_unsorted {
                if index > 0 append(builder, ", ");
                if argument.name != null {
                    if !print_expression_into(builder, cast(*Code_Node) argument.name) return false;
                    append(builder, " = ");
                }
                if !print_expression_into(builder, argument.expression) return false;
            }
            append(builder, ")");
            return true;
    }
    return print_directive(builder, node);
}

print_statement :: (builder: *String_Builder, node: *Compiler.Code_Node) -> bool {
    if node == null return false;
    // Blocks can contain a named aggregate directly, without a declaration
    // wrapper. Only the binding owns the name, never the type expression.
    name: string;
    if node.kind == .STRUCT name = (cast(*Code_Struct) node).name;
    if node.kind == .ENUM name = (cast(*Code_Enum) node).name;
    if name {
        append(builder, name);
        append(builder, " :: ");
    }
    if !print_expression_into(builder, node) return false;
    if node.kind == .BLOCK return true;
    if node.kind == .IF return true;
    if node.kind == .WHILE return true;
    if node.kind == .FOR return true;
    if node.kind == .CASE return true;
    if node.kind == .DEFER return true;
    if node.kind == .PUSH_CONTEXT && (cast(*Code_Push_Context) node).block != null return true;
    if node.kind == .PROCEDURE_HEADER return true;
    if node.kind == .STRUCT return true;
    if node.kind == .ENUM return true;
    if node.kind == .DECLARATION {
        declaration := cast(*Code_Declaration) node;
        if declaration.expression != null
            && (declaration.expression.kind == .STRUCT
                || declaration.expression.kind == .ENUM
                || declaration.expression.kind == .PROCEDURE_HEADER)
        {
            return true;
        }
    }
    append(builder, ";");
    return true;
}
