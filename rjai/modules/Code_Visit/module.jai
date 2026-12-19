#scope_export;
Compiler :: #import "Compiler";
using Compiler;

// Traversal is depth-first in source order, visits each reachable
// child edge, and does not define mutation, skip, or stop behavior.
visit_pre_and_postorder :: (root: *Code_Node, code: Code) #expand {
    visit_node :: (typed_node: *$T) {
        node := cast(*Code_Node) typed_node;
        if node == null return;

        it := node;
        preorder := true;
        #insert code;

        if node.kind == {
          case .IDENT;
          case .NOTE;
          case .ASM;
          case .TYPE_DEFINITION;
            // No child traversal for these kinds.
          case .LITERAL;
            child := cast(*Code_Literal) node;
            if child.value_type == .STRUCT {
                visit_node(child.values.struct_literal_info.type_expression);
                for child.values.struct_literal_info.arguments visit_node(it);
            } else if child.value_type == .ARRAY {
                visit_node(child.values.array_literal_info.element_type);
                visit_node(child.values.array_literal_info.alignment);
                for child.values.array_literal_info.array_members visit_node(it);
            }
          case .EXTRACT;
            visit_node((cast(*Code_Extract) node).from);
          case .LOOP_CONTROL;
            visit_node((cast(*Code_Loop_Control) node).target_ident);
          case .COMPOUND_DECLARATION;
            child := cast(*Code_Compound_Declaration) node;
            visit_node(child.comma_separated_assignment); visit_node(child.declaration_properties);
            visit_node(child.alignment_expression);
          case .DIRECTIVE_IMPORT;
            child := cast(*Code_Directive_Import) node;
            visit_node(child.module_parameters_call); visit_node(child.program_parameters_call);
          case .DECLARATION;
            child := cast(*Code_Declaration) node;
            visit_node(child.type_inst);
            visit_node(child.expression);
          case .PROCEDURE_HEADER;
            child := cast(*Code_Procedure_Header) node;
            for child.arguments visit_node(it);
            for child.returns visit_node(it);
            visit_node(child.constants_block);
            for child.modify_directives visit_node(it);
            visit_node(child.body_or_null);
          case .PROCEDURE_BODY;
            child := cast(*Code_Procedure) node;
            visit_node(child.block);
          case .PROCEDURE_CALL;
            child := cast(*Code_Procedure_Call) node;
            visit_node(child.procedure_expression);
            for child.arguments_unsorted { visit_node(it.name); visit_node(it.expression); }
            visit_node(child.context_modification);
          case .BINARY_OPERATOR;
            child := cast(*Code_Binary_Operator) node;
            visit_node(child.left); visit_node(child.right);
          case .UNARY_OPERATOR;
            visit_node((cast(*Code_Unary_Operator) node).subexpression);
          case .STRUCT;
            child := cast(*Code_Struct) node;
            visit_node(child.arguments_block); visit_node(child.constants_block);
            for child.modify_directives visit_node(it);
            visit_node(child.block);
          case .ENUM;
            child := cast(*Code_Enum) node;
            visit_node(child.internal_type_inst); visit_node(child.block);
          case .TYPE_INSTANTIATION;
            child := cast(*Code_Type_Instantiation) node;
            visit_node(child.type_valued_expression); visit_node(child.type_of_lambda);
            visit_node(child.pointer_to); visit_node(child.array_dimension);
            visit_node(child.array_element_type);
            visit_node(child.type_directive_target); visit_node(child.must_implement);
          case .BLOCK;
            child := cast(*Code_Block) node;
            visit_block_children(child);
          case .IF;
            child := cast(*Code_If) node;
            visit_node(child.condition); visit_node(child.then_block); visit_node(child.else_block);
          case .CASE;
            child := cast(*Code_Case) node;
            visit_node(child.condition); visit_node(child.then_block);
          case .WHILE;
            child := cast(*Code_While) node;
            visit_node(child.condition); visit_node(child.block);
          case .FOR;
            child := cast(*Code_For) node;
            visit_node(child.pointer_condition); visit_node(child.reverse_condition);
            visit_node(child.ident_decl); visit_node(child.index_decl);
            visit_node(child.iteration_expression); visit_node(child.iteration_expression_right);
            visit_node(child.block);
          case .RETURN;
            child := cast(*Code_Return) node;
            for child.arguments_unsorted { visit_node(it.name); visit_node(it.expression); }
          case .DEFER;
            visit_node((cast(*Code_Defer) node).block);
          case .CAST;
            child := cast(*Code_Cast) node;
            visit_node(child.target_type); visit_node(child.expression);
          case .COMMA_SEPARATED_ARGUMENTS;
            child := cast(*Code_Comma_Separated_Arguments) node;
            for child.arguments visit_node(it.node);
          case .DIRECTIVE_CODE;
            visit_node((cast(*Code_Directive_Code) node).expression);
          case .USING;
            child := cast(*Code_Using) node;
            visit_node(child.expression); visit_node(child.filter_expression);
          case .PUSH_CONTEXT;
            child := cast(*Code_Push_Context) node;
            visit_node(child.to_push); visit_node(child.block);
          case .EXPRESSION_QUERY;
            visit_node((cast(*Code_Expression_Query) node).expression_to_query);
          case .TYPE_QUERY;
            visit_node((cast(*Code_Type_Query) node).type_to_query);
          case .DIRECTIVE_RUN;
            visit_node((cast(*Code_Directive_Run) node).procedure);
          case .DIRECTIVE_INSERT;
            child := cast(*Code_Directive_Insert) node;
            visit_node(child.expression); visit_node(child.scope_redirection);
            visit_node(child.break_replacement); visit_node(child.continue_replacement);
            visit_node(child.remove_replacement);
          case .DIRECTIVE_MODIFY;
            visit_node((cast(*Code_Directive_Modify) node).block);
          case .DIRECTIVE_LOCATION;
            visit_node((cast(*Code_Directive_Location) node).expression);
          case .DIRECTIVE_BAKE;
            visit_node((cast(*Code_Directive_Bake) node).procedure_call);
          case .DIRECTIVE_PROCEDURE_NAME;
            visit_node((cast(*Code_Directive_Procedure_Name) node).argument);
          case .DIRECTIVE_POKE_NAME;
            child := cast(*Code_Directive_Poke_Name) node;
            visit_node(child.module_struct);
          case .DIRECTIVE_OVERLAY;
            child := cast(*Code_Directive_Overlay) node;
            visit_node(child.target_expression); visit_node(child.declaration_or_using);
          case .DIRECTIVE_EXISTS;
            child := cast(*Code_Directive_Exists) node;
            visit_node(child.query_expression); visit_node(child.sync_expression);
          case .DIRECTIVE_BYTES;
            visit_node((cast(*Code_Directive_Bytes) node).expression);
          case .DIRECTIVE_MODULE_PARAMETERS;
            child := cast(*Code_Directive_Module_Parameters) node;
            visit_node(child.module_parameters); visit_node(child.program_parameters);
            visit_node(child.common_code);
          case .DIRECTIVE_ADD_CONTEXT;
            visit_node((cast(*Code_Directive_Add_Context) node).expression);
          case;
            // Unknown future kinds remain visible as nodes, even when this
            // Compiler version does not expose their child layout.
        }

        it = node;
        preorder = false;
        #insert code;
    }

    visit_block_children :: (block: *Code_Block) {
        member_index := 0;
        statement_index := 0;
        while member_index < block.members.count || statement_index < block.statements.count {
            take_member := statement_index >= block.statements.count;
            if member_index < block.members.count && statement_index < block.statements.count {
                member := block.members[member_index];
                statement := block.statements[statement_index];
                take_member = member.location.l0 < statement.location.l0 ||
                    (member.location.l0 == statement.location.l0 && member.location.c0 <= statement.location.c0);
            }
            if take_member {
                visit_node(block.members[member_index]);
                member_index += 1;
            } else {
                visit_node(block.statements[statement_index]);
                statement_index += 1;
            }
        }
    }

    visit_node(root);
}
