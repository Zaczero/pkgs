#import "Basic";
#load "module.jai";

main :: () {
    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;
    workspace: C_Expression_Workspace;
    c_workspace_init(*generation, *workspace);
    defer c_workspace_dispose(*workspace);
    _, unused_added := add_c_expression_node(*workspace, .{kind = .ZERO});
    operand, added := add_c_expression_node(*workspace, .{kind = .LITERAL, text = "7"});
    assert(unused_added && added && operand.value == 1);
    array_add(*workspace.operands, operand);

    frame: C_Operator_Frame = .{
        kind = .CAST,
        type_name = "float",
        list_initialization = true,
        selected_type = .{kind = .FLOAT, float_width = 32},
    };
    assert(c_apply_operator(*workspace, frame));
    cast_root := workspace.operands[0];
    cast_node := workspace.nodes[cast_root.value];
    assert(cast_node.kind == .CAST && cast_node.text == "float");
    assert(cast_node.left.value == operand.value && cast_node.list_initialization);
    assert(cast_node.selected_type.kind == .FLOAT && cast_node.selected_type.float_width == 32);

    frame.kind = .UNARY;
    frame.operation = "&";
    assert(c_apply_operator(*workspace, frame));
    address_root := workspace.operands[0];
    assert(workspace.nodes[address_root.value].kind == .ADDRESS);
    assert(workspace.nodes[address_root.value].text == "&");
    assert(workspace.nodes[address_root.value].left.value == cast_root.value);

    frame.operation = "-";
    assert(c_apply_operator(*workspace, frame));
    unary_root := workspace.operands[0];
    assert(workspace.nodes[unary_root.value].kind == .UNARY);
    assert(workspace.nodes[unary_root.value].text == "-");
    assert(workspace.nodes[unary_root.value].left.value == address_root.value);

    right, right_added := add_c_expression_node(*workspace, .{kind = .LITERAL, text = "9"});
    assert(right_added);
    array_add(*workspace.operands, right);
    frame.kind = .BINARY;
    frame.operation = "+";
    assert(c_apply_operator(*workspace, frame));
    binary_root := workspace.operands[0];
    assert(workspace.nodes[binary_root.value].kind == .BINARY);
    assert(workspace.nodes[binary_root.value].left.value == unary_root.value);
    assert(workspace.nodes[binary_root.value].right.value == right.value);

    frame.kind = .CONDITIONAL_ELSE;
    frame.condition = operand;
    frame.middle = right;
    assert(c_apply_operator(*workspace, frame));
    conditional_root := workspace.operands[0];
    assert(workspace.nodes[conditional_root.value].kind == .CONDITIONAL);
    assert(workspace.nodes[conditional_root.value].left.value == operand.value);
    assert(workspace.nodes[conditional_root.value].right.value == right.value);
    assert(workspace.nodes[conditional_root.value].third.value == binary_root.value);
    assert(workspace.operands.count == 1 && generation.success);
    print("C operator recipes preserve node kinds and edges\n");
}
