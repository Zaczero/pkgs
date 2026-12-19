#[path = "owners.rs"]
mod owners;

use std::sync::Arc;

use jai_base::{FileId, UnitId};

use super::*;
use crate::CodeTreeStore;

mod module_paths;

fn assert_quoted_block(
    tree: &CodeTree,
    fragment: &Fragment,
    scope: ScopeRef,
    context: CodeSyntaxContextId,
) {
    assert_eq!(tree.classification, Class::Block);
    assert_eq!(tree.capture_scope, Some(scope));
    let range = fragment.span();
    let content = TextRange {
        start: range.start + 1,
        end: range.end - 1,
    };
    assert_eq!(tree.source_location(tree.root).unwrap().range, content);
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        fragment.text(content)
    );
    for entry in tree.preorder().unwrap() {
        let node = tree.node(entry.node).unwrap();
        let location = tree.source_location(node.id).unwrap();
        assert_eq!(location.owner, scope.source);
        assert_eq!(location.file, scope.file);
        assert!(content.start <= location.range.start && location.range.end <= content.end);
        assert_eq!(node.source.syntax_context(), Some(context));
        assert!(tree.authored_occurrence(node.id).is_none());
    }
}

#[test]
fn distinct_cold_quotes_project_editable_occurrences_in_the_shared_file() {
    let mut bytes = vec![b' '; 4096];
    bytes.extend_from_slice(b"\nmain :: () {\n a := #code { consume(1 + 2); };\n b := #code { result := item.member + 3; };\n c := #code { result := item.member[3]; };\n}\n");
    let bytes: Arc<[u8]> = bytes.into();
    let scope = ScopeRef {
        source: UnitId(2).into(),
        file: FileId(3),
        scope: 4,
    };
    let context = CodeSyntaxContextId(17);
    let file = jai_ir::IrFile::parse(scope.file, bytes.clone());
    let (main, _) = file.outline().declarations().next().unwrap();
    let body = file.lower_procedure_body(main).unwrap();
    let mut quotes = vec![];
    for id in body.expr_ids() {
        if let ExprView::Quoted { syntax } = body.expr(id) {
            quotes.push(body.lower_quote(syntax).unwrap());
        }
    }
    assert_eq!(quotes.len(), 3);
    for (i, fragment) in quotes.iter().enumerate() {
        let tree = fragment_tree(scope, fragment, context).unwrap().unwrap();
        assert_eq!(
            tree.source.as_ptr(),
            bytes.as_ptr(),
            "absolute ranges share their admitted backing"
        );
        assert_quoted_block(&tree, fragment, scope, context);
        let (operation, operand) = if i == 0 {
            let call = child(&tree, tree.root, Role::BlockStatement(0));
            let callee = child(&tree, call, Role::CallProcedureExpression);
            assert_eq!(tree.render_bytes(callee).unwrap(), b"consume");
            (
                child(&tree, call, Role::CallArgumentExpression(0)),
                Role::BinaryLeft,
            )
        } else {
            let decl = child(&tree, tree.root, Role::BlockStatement(0));
            assert!(
                tree.node(decl)
                    .unwrap()
                    .flags
                    .contains(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT)
            );
            let expr = child(&tree, decl, Role::DeclarationExpression);
            let member = child(&tree, expr, Role::BinaryLeft);
            assert_eq!(
                tree.node(member).unwrap().operator_type,
                Some(u32::from(b'.'))
            );
            let selector = child(&tree, member, Role::BinaryRight);
            assert_eq!(tree.render_bytes(selector).unwrap(), b"member");
            (expr, Role::BinaryRight)
        };
        let operator = if i == 2 {
            jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT
        } else {
            u32::from(b'+')
        };
        assert_eq!(tree.node(operation).unwrap().operator_type, Some(operator));
        let number = child(&tree, operation, operand);
        let value = if i == 0 { 1 } else { 3 };
        assert!(
            matches!(tree.node(number).unwrap().literal, Some(crate::CodeLiteralValue::Number { s64: Some(n), .. }) if n == value)
        );
        let mut store = CodeTreeStore::new();
        let original = store.publish(tree).unwrap();
        let mut edits = store.begin_journal(original.version()).unwrap();
        edits.set_literal_s64(original.handle(number), 29).unwrap();
        let version = edits.commit(&mut store).unwrap();
        let successor = store.published(version).unwrap();
        let expected = [
            " consume(29 + 2); ",
            " result := item.member + 29; ",
            " result := item.member[29]; ",
        ][i];
        assert_eq!(successor.render_node(successor.root).unwrap(), expected);
        assert_ne!(original.render_node(original.root).unwrap(), expected);
    }
}

#[test]
fn argument_capture_keeps_absolute_spelling_and_an_explicit_context_reset() {
    for (argument, edited) in [
        ("a /*gap*/ + 1", "a /*gap*/ + 42"),
        ("object.field + 1", "object.field + 42"),
        ("object.field[1]", "object.field[42]"),
    ] {
        let source: Arc<[u8]> = format!("main :: () {{ consume({argument}); }}")
            .into_bytes()
            .into();
        let scope = ScopeRef {
            source: UnitId(1).into(),
            file: FileId(3),
            scope: 4,
        };
        let ir = jai_ir::IrFile::parse(scope.file, source.clone());
        let (main, _) = ir.outline().declarations().next().unwrap();
        let body = ir.lower_procedure_body(main).unwrap();
        let (expr, rhs) = body
            .expr_ids()
            .find_map(|id| match body.expr(id) {
                ExprView::Binary { rhs, .. } => Some((id, rhs)),
                ExprView::Index { indices, .. } => Some((id, body.list(indices).next()?)),
                _ => None,
            })
            .unwrap();
        let fragment = body
            .subfragment(FragmentRoot::Expression(expr))
            .unwrap()
            .with_node_contexts(
                jai_ir::NodeCtxOverrides::new(vec![(
                    LocalNode::Expression(rhs),
                    jai_ir::ROOT_SYNTAX_CONTEXT,
                )])
                .unwrap(),
            );
        let context = CodeSyntaxContextId(99);
        let mut tree = fragment_tree(scope, &fragment, context).unwrap().unwrap();
        let rhs = tree
            .node(tree.root)
            .unwrap()
            .child(Role::BinaryRight)
            .unwrap();
        assert_eq!(tree.source.as_ptr(), source.as_ptr());
        assert_eq!(
            tree.node(rhs).unwrap().source.syntax_context(),
            Some(CodeSyntaxContextId(0))
        );
        assert_eq!(
            tree.node(tree.root).unwrap().source.syntax_context(),
            Some(context)
        );
        assert_eq!(
            tree.node(tree.root)
                .unwrap()
                .source
                .location()
                .unwrap()
                .range,
            fragment.span()
        );
        assert_eq!(tree.render_node(tree.root).unwrap(), argument);
        tree.set_literal_s64(rhs, 42).unwrap();
        assert_eq!(tree.render_node(tree.root).unwrap(), edited);
    }
}

#[test]
fn bare_declaration_keeps_only_authored_padding_and_its_own_context() {
    for (quote, expected) in [
        ("#code\ta_constant :: 10;", "\ta_constant :: 10"),
        ("#code\ta := table[0];", "\ta := table[0]"),
        ("#code/*separator*/a := table[0];", "a := table[0]"),
        ("#code\ta := Vector3.{1,2,3};", "\ta := Vector3.{1,2,3}"),
        (
            "#code/*separator*/a := Vector3.{1,2,3};",
            "a := Vector3.{1,2,3}",
        ),
    ] {
        let source: Arc<[u8]> = format!("// λ\ncode :: {quote}").into_bytes().into();
        let scope = ScopeRef {
            source: UnitId(1).into(),
            file: FileId(3),
            scope: 4,
        };
        let file = jai_ir::IrFile::parse(scope.file, source.clone());
        let (code, _) = file.outline().declarations().next().unwrap();
        let declaration = file.lower_declaration(code).unwrap();
        let syntax = declaration
            .expr_ids()
            .find_map(|expr| match declaration.expr(expr) {
                ExprView::Quoted { syntax } => Some(syntax),
                _ => None,
            })
            .unwrap();
        let capture = declaration.lower_quote(syntax).unwrap();
        let FragmentRoot::Statement(id) = capture.root() else {
            panic!("quoted statement")
        };
        let StmtView::Decl { decl } = capture.stmt(id) else {
            panic!("quoted declaration")
        };
        let capture = capture.with_node_contexts(
            jai_ir::NodeCtxOverrides::new(vec![(
                LocalNode::Declaration(decl),
                jai_ir::ROOT_SYNTAX_CONTEXT,
            )])
            .unwrap(),
        );
        let tree = fragment_tree(scope, &capture, CodeSyntaxContextId(11))
            .unwrap()
            .expect(quote);
        assert_eq!(
            tree.node(tree.root).unwrap().source.syntax_context(),
            Some(CodeSyntaxContextId(0))
        );
        assert_eq!(tree.source.as_ptr(), source.as_ptr());
        assert_eq!(tree.source_location(tree.root).unwrap().file, scope.file);
        assert_eq!(tree.render_bytes(tree.root).unwrap(), expected.as_bytes());
        assert_eq!(tree.nodes[tree.root.0 as usize].kind, Kind::Declaration);
        assert!(
            tree.nodes[tree.root.0 as usize]
                .flags
                .contains(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT)
        );
        assert!(
            tree.nodes[tree.root.0 as usize]
                .child(Role::DeclarationExpression)
                .is_some()
        );
    }
}

#[test]
fn brace_argument_edits_keep_statement_order_and_local_contexts() {
    let source: Arc<[u8]> =
        b"// padding\r\nmain :: () { consume({ a := table[0]; return table[1]; }); }"
            .as_slice()
            .into();
    let scope = ScopeRef {
        source: UnitId(2).into(),
        file: FileId(3),
        scope: 4,
    };
    let file = jai_ir::IrFile::parse(scope.file, source.clone());
    let (main, _) = file.outline().declarations().next().unwrap();
    let body = file.lower_procedure_body(main).unwrap();
    assert!(body.replay_diagnostics().is_empty());
    let block = body
        .expr_ids()
        .find_map(|id| match body.expr(id) {
            ExprView::BareBrace { body, .. } => Some(body),
            _ => None,
        })
        .unwrap();
    let rhs = body
        .expr_ids()
        .find(|&id| body.text(body.expr_span(id)) == b"1")
        .unwrap();
    let fragment = body
        .subfragment(FragmentRoot::Statement(block))
        .unwrap()
        .with_node_contexts(
            jai_ir::NodeCtxOverrides::new(vec![
                (LocalNode::Statement(block), jai_ir::ROOT_SYNTAX_CONTEXT),
                (LocalNode::Expression(rhs), jai_ir::ROOT_SYNTAX_CONTEXT),
            ])
            .unwrap(),
        );
    let context = CodeSyntaxContextId(17);
    let mut tree = fragment_tree(scope, &fragment, context).unwrap().unwrap();
    assert_eq!(tree.classification, Class::Block);
    assert_eq!(tree.capture_scope, Some(scope));
    assert_eq!(tree.source.as_ptr(), source.as_ptr());
    assert!(
        tree.nodes
            .iter()
            .all(|node| tree.authored_occurrence(node.id).is_none())
    );
    let root = tree.node(tree.root).unwrap();
    assert_eq!(root.source.syntax_context(), Some(CodeSyntaxContextId(0)));
    let decl = tree
        .node(root.child(Role::BlockStatement(0)).unwrap())
        .unwrap();
    assert_eq!(decl.kind, Kind::Declaration);
    assert_eq!(decl.source.syntax_context(), Some(context));
    let ret = tree
        .node(root.child(Role::BlockStatement(1)).unwrap())
        .unwrap();
    let subscript = tree
        .node(ret.child(Role::ReturnArgumentExpression(0)).unwrap())
        .unwrap();
    assert_eq!(subscript.source.syntax_context(), Some(context));
    let index = subscript.child(Role::BinaryRight).unwrap();
    assert_eq!(
        tree.source_location(index).unwrap().range,
        body.expr_span(rhs)
    );
    assert_eq!(
        tree.node(index).unwrap().source.syntax_context(),
        Some(CodeSyntaxContextId(0))
    );
    assert!(tree.set_literal_s64(index, 9).unwrap());
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" a := table[0]; return table[9]; "
    );
}

#[test]
fn nested_braced_and_bare_quotes_keep_separate_editable_payloads() {
    let source: Arc<[u8]> = b"// padding\r\nouter :: #code {\n first :: #code { value := 17; };\n second :: #code other := 23;\n};\n".as_slice().into();
    let scope = ScopeRef {
        source: UnitId(2).into(),
        file: FileId(3),
        scope: 4,
    };
    let context = CodeSyntaxContextId(17);
    let file = jai_ir::IrFile::parse(scope.file, source.clone());
    let (outer, _) = file.outline().declarations().next().unwrap();
    let declaration = file.lower_declaration(outer).unwrap();
    let syntax = declaration
        .expr_ids()
        .find_map(|id| match declaration.expr(id) {
            ExprView::Quoted { syntax } => Some(syntax),
            _ => None,
        })
        .unwrap();
    let fragment = declaration.lower_quote(syntax).unwrap();
    let mut tree = fragment_tree(scope, &fragment, context).unwrap().unwrap();
    assert_eq!(tree.source.as_ptr(), source.as_ptr());
    assert_quoted_block(&tree, &fragment, scope, context);
    let payloads: Vec<_> = tree
        .nodes
        .iter()
        .filter(|n| n.kind == Kind::Directive(jai_parse::DirectiveKind::Code))
        .map(|n| n.child(Role::DirectiveExpression).unwrap())
        .collect();
    let [blocked, bare] = *payloads.as_slice() else {
        panic!("expected one graph node for each nested quotation")
    };
    assert_eq!(tree.node(blocked).unwrap().kind, Kind::Block);
    assert_eq!(tree.node(bare).unwrap().kind, Kind::Declaration);
    for (i, payload) in [blocked, bare].into_iter().enumerate() {
        let decl = child(&tree, tree.root, Role::BlockMember(i as u32));
        let quote = child(&tree, decl, Role::DeclarationExpression);
        assert_eq!(child(&tree, quote, Role::DirectiveExpression), payload);
        assert!(
            tree.node(decl)
                .unwrap()
                .flags
                .contains(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT)
        );
        assert!(matches!(
            tree.node(quote).unwrap().metadata,
            crate::CodeNodeData::DirectiveCode { flags } if flags.is_empty()
        ));
    }
    let inner = child(&tree, blocked, Role::BlockStatement(0));
    let inner_value = child(&tree, inner, Role::DeclarationExpression);
    assert_eq!(tree.render_bytes(inner_value).unwrap(), b"17");
    let bare_value = tree
        .node(bare)
        .unwrap()
        .child(Role::DeclarationExpression)
        .unwrap();
    assert!(tree.set_literal_s64(bare_value, 29).unwrap());
    assert_eq!(tree.render_bytes(blocked).unwrap(), b" value := 17; ");
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"\n first :: #code { value := 17; };\n second :: #code other := 29;\n"
    );
}

#[test]
fn malformed_quoted_projection_preserves_the_failure_and_authored_range() {
    let source: Arc<[u8]> = b"// padding padding\nouter :: #code { #unknown { value := 7; } };"
        .as_slice()
        .into();
    let file_id = FileId(3);
    let file = jai_ir::IrFile::parse(file_id, source.clone());
    let (outer, _) = file.outline().declarations().next().unwrap();
    let declaration = file.lower_declaration(outer).unwrap();
    let syntax = declaration
        .expr_ids()
        .find_map(|id| match declaration.expr(id) {
            ExprView::Quoted { syntax } => Some(syntax),
            _ => None,
        })
        .unwrap();
    let fragment = declaration.lower_quote(syntax).unwrap();
    let scope = ScopeRef {
        source: UnitId(2).into(),
        file: file_id,
        scope: 4,
    };
    let error = fragment_tree(scope, &fragment, CodeSyntaxContextId(0)).unwrap_err();
    let range = error.source_range();
    assert!(
        matches!(error, CaptureError::Projection(projection) if matches!(*projection, crate::CodeProjectionError::UnclassifiedDirectiveChild { directive: jai_parse::DirectiveKind::Unknown, .. }))
    );
    assert_eq!(
        &source[range.start as usize..range.end as usize],
        b"{ value := 7; }"
    );
}

fn child(tree: &CodeTree, parent: CodeNodeId, role: Role) -> CodeNodeId {
    tree.node(parent).unwrap().child(role).unwrap()
}

fn lower_quote(payload: &str) -> (ScopeRef, Arc<[u8]>, Fragment) {
    let source: Arc<[u8]> = format!("// λ\r\nquote :: #code {payload}")
        .into_bytes()
        .into();
    let scope = ScopeRef {
        source: UnitId(1).into(),
        file: FileId(3),
        scope: 4,
    };
    let file = jai_ir::IrFile::parse(scope.file, source.clone());
    assert!(file.diagnostics().next().is_none(), "{payload}");
    let (quote, _) = file.outline().declarations().next().unwrap();
    let declaration = file.lower_declaration(quote).unwrap();
    let syntax = declaration
        .expr_ids()
        .find_map(|expr| match declaration.expr(expr) {
            ExprView::Quoted { syntax } => Some(syntax),
            _ => None,
        })
        .unwrap();
    let capture = declaration.lower_quote(syntax).unwrap();
    (scope, source, capture)
}

fn admitted_quote(payload: &str) -> CodeTree {
    let (scope, source, capture) = lower_quote(payload);
    let context = CodeSyntaxContextId(17);
    let tree = fragment_tree(scope, &capture, context)
        .unwrap()
        .expect(payload);
    assert_eq!(tree.capture_scope, Some(scope));
    assert_eq!(tree.source.as_ptr(), source.as_ptr());
    assert!(tree.nodes.iter().all(|node| {
        node.source.syntax_context() == Some(context) && tree.authored_occurrence(node.id).is_none()
    }));
    tree
}

#[test]
fn admitted_quote_assignments_keep_places_and_value_lists_editable() {
    let mut tree = admitted_quote("{ { event.value += 5; } x, y = table[0], 10; }");
    let root = tree.node(tree.root).unwrap();
    let nested = root.child(Role::BlockStatement(0)).unwrap();
    let update = child(&tree, nested, Role::BlockStatement(0));
    let pair = root.child(Role::BlockStatement(1)).unwrap();
    let values = child(&tree, pair, Role::BinaryRight);
    let last = child(&tree, values, Role::BinaryOperand(1));
    assert_eq!(tree.render_bytes(update).unwrap(), b"event.value += 5");
    tree.set_literal_s64(last, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" { event.value += 5; } x, y = table[0], 42; "
    );
}

#[test]
fn admitted_quote_array_type_and_leading_dot_preserve_the_written_operands() {
    let mut tree = admitted_quote("[2]Color.[.RED, .GREEN]");
    let array = tree.node(tree.root).unwrap();
    let ty = array.child(Role::ArrayLiteralElementType).unwrap();
    assert_eq!(tree.render_bytes(ty).unwrap(), b"Color");
    let first = array.child(Role::ArrayLiteralMember(0)).unwrap();
    let name = child(&tree, first, Role::BinaryLeft);
    tree.set_identifier_name(name, "BLUE".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"[2]Color.[.BLUE, .GREEN]"
    );
}

#[test]
fn admitted_quote_keeps_named_types_distinct_from_block_members_and_procedures() {
    let mut tree = admitted_quote("Args :: /* keep */ struct { value: s32; }");
    let ty = child(&tree, tree.root, Role::DeclarationType);
    let structure = child(&tree, ty, Role::TypeValuedExpression);
    tree.set_declaration_name(structure, "Renamed".into())
        .unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" Renamed :: /* keep */ struct { value: s32; }"
    );
    let tree = admitted_quote("{ Args :: struct { value: s32; }; x: Args; }");
    let root = tree.node(tree.root).unwrap();
    let structure = root.child(Role::BlockMember(0)).unwrap();
    assert_eq!(tree.node(structure).unwrap().kind, Kind::Struct);
    let semi = root.child(Role::BlockStatement(0)).unwrap();
    assert_eq!(tree.render_bytes(semi).unwrap(), b";");
    let block = child(&tree, structure, Role::StructDeclarationBlock);
    let field = child(&tree, block, Role::BlockMember(0));
    assert!(
        tree.node(field)
            .unwrap()
            .flags
            .contains(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT)
    );
    let tree = admitted_quote("example :: () -> s32 { return 1; };");
    assert_eq!(tree.node(tree.root).unwrap().kind, Kind::ProcedureHeader);
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"example :: () -> s32 { return 1; }"
    );
}

#[test]
fn admitted_quote_directive_and_conditional_slots_keep_original_ranges() {
    let mut tree = admitted_quote("{ inner := #code { return 3; }; return #insert inner; }");
    let ret = child(&tree, tree.root, Role::BlockStatement(2));
    let insert = child(&tree, ret, Role::ReturnArgumentExpression(0));
    let operand = child(&tree, insert, Role::DirectiveInsertExpression(0));
    tree.set_identifier_name(operand, "other".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" inner := #code { return 3; }; return #insert other; "
    );
    let tree = admitted_quote("if true { return; } else { return; }");
    let body = child(&tree, tree.root, Role::IfThenBlock);
    assert_eq!(tree.render_bytes(body).unwrap(), b"{ return; }");
    let mut tree = admitted_quote("ifx ok then #location(item) else #caller_location");
    let body = child(&tree, tree.root, Role::DirectiveConditionalBody);
    let operand = child(&tree, body, Role::DirectiveExpression);
    tree.set_identifier_name(operand, "updated".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"ifx ok then #location(updated) else #caller_location"
    );
    let tree = admitted_quote("#location");
    let omitted = child(&tree, tree.root, Role::DirectiveExpression);
    assert_eq!(tree.render_bytes(omitted).unwrap(), b"");
}

#[test]
fn admitted_quote_options_and_return_keep_independent_editable_operands() {
    let mut tree = admitted_quote(
        "{ using x: s32; #insert (remove = { table.count -= 1; }) body; return #code { n := 2; }; }",
    );
    let member = child(&tree, tree.root, Role::BlockStatement(0));
    assert_eq!(tree.render_bytes(member).unwrap(), b"using x: s32;");
    let insert = child(&tree, tree.root, Role::BlockStatement(1));
    let replacement = child(&tree, insert, Role::DirectiveInsertRemoveReplacement);
    let update = child(&tree, replacement, Role::AggregateElement(0));
    let rhs = child(&tree, update, Role::BinaryRight);
    let ret = child(&tree, tree.root, Role::BlockStatement(2));
    let code = child(&tree, ret, Role::ReturnArgumentExpression(0));
    let body = child(&tree, code, Role::DirectiveExpression);
    let local = child(&tree, body, Role::BlockStatement(0));
    let init = child(&tree, local, Role::DeclarationExpression);
    tree.set_literal_s64(rhs, 3).unwrap();
    tree.set_literal_s64(init, 4).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" using x: s32; #insert (remove = { table.count -= 3; }) body; return #code { n := 4; }; "
    );
}

#[test]
fn directive_parentheses_do_not_hide_the_operand_context_override() {
    let source = b"main :: () { consume(#location(item)); }";
    let scope = ScopeRef {
        source: UnitId(1).into(),
        file: FileId(3),
        scope: 4,
    };
    let ir = jai_ir::IrFile::parse(scope.file, source.as_slice().into());
    let (main, _) = ir.outline().declarations().next().unwrap();
    let body = ir.lower_procedure_body(main).unwrap();
    let expr = |name: &[u8]| {
        body.expr_ids()
            .find(|&id| body.text(body.expr_span(id)) == name)
            .unwrap()
    };
    let arg = expr(b"#location(item)".as_slice());
    let item = expr(b"item".as_slice());
    let capture = body
        .subfragment(FragmentRoot::Expression(arg))
        .unwrap()
        .with_node_contexts(
            jai_ir::NodeCtxOverrides::new(vec![(
                LocalNode::Expression(item),
                jai_ir::ROOT_SYNTAX_CONTEXT,
            )])
            .unwrap(),
        );
    let context = CodeSyntaxContextId(7);
    let tree = fragment_tree(scope, &capture, context).unwrap().unwrap();
    let operand = child(&tree, tree.root, Role::DirectiveExpression);
    assert_eq!(
        tree.node(tree.root).unwrap().source.syntax_context(),
        Some(context)
    );
    assert_eq!(
        tree.node(operand).unwrap().source.syntax_context(),
        Some(CodeSyntaxContextId(0))
    );
}

#[test]
fn admitted_control_quotes_project_the_transfer_not_a_live_statement() {
    let tree = admitted_quote("continue");
    assert_eq!(tree.node(tree.root).unwrap().kind, Kind::Continue);
    let tree = admitted_quote("defer continue;");
    assert_eq!(tree.node(tree.root).unwrap().kind, Kind::Defer);
    let body = child(&tree, tree.root, Role::DeferBlock);
    let jump = child(&tree, body, Role::BlockStatement(0));
    assert_eq!(tree.node(jump).unwrap().kind, Kind::Continue);
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b"defer continue;");
}

#[test]
fn admitted_unbraced_ifx_switch_leaves_its_quoted_outer_else() {
    let payload = "if enabled ifx mode == { case 1; act(); } else fallback();";
    let (scope, _, fragment) = lower_quote(payload);
    assert!(fragment.replay_diagnostics().is_empty());
    let FragmentRoot::Statement(root) = fragment.root() else {
        panic!("quoted statement");
    };
    let StmtView::If(outer) = fragment.stmt(root) else {
        panic!("outer if");
    };
    assert!(outer.no.is_some());
    assert!(matches!(fragment.stmt(outer.yes.unwrap()),
        StmtView::If(inner) if inner.is_switch && inner.no.is_none()));

    let tree = fragment_tree(scope, &fragment, CodeSyntaxContextId(17))
        .unwrap()
        .unwrap();
    let yes = child(&tree, tree.root, Role::IfThenBlock);
    let switch = child(&tree, yes, Role::BlockStatement(0));
    assert!(matches!(tree.node(switch).unwrap().metadata,
        crate::CodeNodeData::If { flags, .. }
        if flags.contains(crate::CodeIfFlags::IS_SWITCH_STATEMENT)));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), payload.as_bytes());
}

#[test]
fn admitted_standalone_case_owns_its_editable_arm_on_replay() {
    let tree = admitted_quote("case -1;");
    assert_eq!(tree.node(tree.root).unwrap().kind, Kind::Case);
    let condition = child(&tree, tree.root, Role::CaseCondition);
    assert_eq!(tree.render_bytes(condition).unwrap(), b"-1");
    let empty = child(&tree, tree.root, Role::CaseThenBlock);
    assert_eq!(tree.render_bytes(empty).unwrap(), b"");

    let mut tree = admitted_quote("case; self.position = 0;");
    assert!(
        tree.node(tree.root)
            .unwrap()
            .child(Role::CaseCondition)
            .is_none()
    );
    let body = child(&tree, tree.root, Role::CaseThenBlock);
    let reset = child(&tree, body, Role::BlockStatement(0));
    let rhs = child(&tree, reset, Role::BinaryRight);
    tree.set_literal_s64(rhs, 3).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"case; self.position = 3;"
    );
}

#[test]
fn admitted_insert_transfer_hooks_are_statements_not_extra_expression_slots() {
    let (scope, _, capture) = lower_quote("{ #insert(break=return, continue=break outer) body; }");
    let directive = capture
        .stmt_ids()
        .find_map(|id| match capture.stmt(id) {
            StmtView::Directive { directive } => Some(directive),
            _ => None,
        })
        .unwrap();
    let hook = capture
        .insert_hook_body(
            directive,
            jai_ir::DirectiveInsertOptionKind::BreakReplacement,
        )
        .unwrap();
    assert!(
        matches!(capture.stmt(hook), StmtView::Return { values, backticks: 0 } if capture.list(values).len() == 0)
    );

    let tree = fragment_tree(scope, &capture, CodeSyntaxContextId(17))
        .unwrap()
        .unwrap();
    let insert = child(&tree, tree.root, Role::BlockStatement(0));
    let ret = child(&tree, insert, Role::DirectiveInsertBreakReplacement);
    let jump = child(&tree, insert, Role::DirectiveInsertContinueReplacement);
    let label = child(&tree, jump, Role::LoopControlTarget);
    assert_eq!(tree.node(ret).unwrap().kind, Kind::Return);
    assert_eq!(tree.render_bytes(label).unwrap(), b"outer");
    let value = child(&tree, insert, Role::DirectiveInsertExpression(0));
    assert_eq!(tree.expression_node_ids.as_slice(), &[insert, value]);
    assert_eq!(tree.render_bytes(value).unwrap(), b"body");
}

#[test]
fn admitted_cases_keep_the_marker_and_body_intervals_separate() {
    let mut tree =
        admitted_quote("{ if value == { case 1; // gap\ncase 2; #through; case; return 3; } }");
    let branch = child(&tree, tree.root, Role::BlockStatement(0));
    assert!(matches!(
        tree.node(branch).unwrap().metadata,
        crate::CodeNodeData::If {
            flags: crate::CodeIfFlags::IS_SWITCH_STATEMENT,
            ..
        }
    ));
    let block = child(&tree, branch, Role::IfThenBlock);
    let [first, second, default] = [0, 1, 2].map(|i| child(&tree, block, Role::BlockStatement(i)));
    let then = |id| child(&tree, id, Role::CaseThenBlock);
    assert_eq!(tree.render_bytes(then(first)).unwrap(), b" // gap\n");
    assert_eq!(tree.render_bytes(then(second)).unwrap(), b" #through; ");
    assert_eq!(tree.render_bytes(then(default)).unwrap(), b" return 3;");
    assert!(matches!(
        tree.node(second).unwrap().metadata,
        crate::CodeNodeData::Case {
            marked_as_fallthrough: true
        }
    ));
    assert!(
        tree.node(default)
            .unwrap()
            .child(Role::CaseCondition)
            .is_none()
    );
    let value = child(&tree, second, Role::CaseCondition);
    let ret = child(&tree, then(default), Role::BlockStatement(0));
    let result = child(&tree, ret, Role::ReturnArgumentExpression(0));
    tree.set_literal_s64(value, 20).unwrap();
    tree.set_literal_s64(result, 30).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" if value == { case 1; // gap\ncase 20; #through; case; return 30; } "
    );
}

#[test]
fn admitted_assert_distinguishes_grouped_operand_and_statement_terminator() {
    let mut tree = admitted_quote("{ #assert(true); #assert x; }");
    let [grouped, plain] = [0, 1].map(|i| {
        let statement = child(&tree, tree.root, Role::BlockStatement(i));
        let assertion = child(&tree, statement, Role::DirectiveExpression);
        child(&tree, assertion, Role::DirectiveAssertArgument(0))
    });
    assert_eq!(tree.node_text(grouped).unwrap(), "true");
    tree.set_identifier_name(grouped, "check".into()).unwrap();
    tree.set_identifier_name(plain, "test".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" #assert(check); #assert test; "
    );
}

#[test]
fn admitted_braced_run_presents_both_roles_but_emits_the_opener_once() {
    let mut tree = admitted_quote("{ #run { evaluate(); } }");
    let run = child(&tree, tree.root, Role::BlockStatement(0));
    let opener = child(&tree, run, Role::DirectiveExpression);
    let body = child(&tree, run, Role::DirectiveProcedure);
    let call = child(&tree, body, Role::BlockStatement(0));
    let procedure = child(&tree, call, Role::CallProcedureExpression);
    assert_eq!(tree.expression_node_ids.as_slice(), &[
        opener, call, procedure
    ]);
    assert_eq!(tree.render_bytes(opener).unwrap(), b"{");
    assert_eq!(tree.render_bytes(body).unwrap(), b"{ evaluate(); }");
    tree.set_identifier_name(procedure, "updated".into())
        .unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" #run { updated(); } "
    );
}

#[test]
fn admitted_insert_options_do_not_consume_the_expression_slot() {
    let mut tree =
        admitted_quote("{ #insert,scope(parent) foo; #insert -> string { return \"x\"; } }");
    let [scoped, generated] = [0, 1].map(|i| child(&tree, tree.root, Role::BlockStatement(i)));
    let value = child(&tree, scoped, Role::DirectiveInsertExpression(0));
    let result = child(&tree, generated, Role::DirectiveInsertExpression(0));
    let expansion = child(&tree, generated, Role::DirectiveInsertExpansion);
    assert_eq!(tree.expression_node_ids.as_slice(), &[
        scoped, value, generated, result, expansion
    ]);
    assert_eq!(tree.render_bytes(expansion).unwrap(), b"{ return \"x\"; }");
    tree.set_identifier_name(value, "bar".into()).unwrap();
    tree.set_identifier_name(result, "Code".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" #insert,scope(parent) bar; #insert -> Code { return \"x\"; } "
    );
}

#[test]
fn admitted_backtick_names_and_type_directives_keep_their_full_spelling() {
    let tree = admitted_quote("{ `it := 5; foo(`it); }");
    let call = child(&tree, tree.root, Role::BlockStatement(1));
    let name = child(&tree, call, Role::CallArgumentExpression(0));
    assert!(
        matches!(tree.node(name).unwrap().metadata, crate::CodeNodeData::Ident { flags, .. } if flags.contains(crate::CodeIdentFlags::HAS_SCOPE_MODIFIER))
    );
    assert_eq!(tree.node_text(name).unwrap(), "`it");
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" `it := 5; foo(`it); "
    );
    let mut tree = admitted_quote("#type,distinct int");
    assert_eq!(tree.node(tree.root).unwrap().kind, Kind::TypeInstantiation);
    let target = child(&tree, tree.root, Role::TypeDirectiveTarget);
    assert_eq!(tree.node(target).unwrap().kind, Kind::TypeInstantiation);
    let name = child(&tree, target, Role::TypeValuedExpression);
    assert_eq!(tree.expression_node_ids.as_slice(), &[tree.root]);
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b"#type,distinct int");
    tree.set_identifier_name(name, "u64".into()).unwrap();
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b"#type,distinct u64");
}

#[test]
fn nested_type_directives_keep_modifiers_on_their_own_wrapper() {
    let mut tree = admitted_quote("#type #type,distinct int");
    assert_eq!(tree.expression_node_ids.as_slice(), &[tree.root]);
    let inner = child(&tree, tree.root, Role::TypeDirectiveTarget);
    let ty = child(&tree, inner, Role::TypeDirectiveTarget);
    let name = child(&tree, ty, Role::TypeValuedExpression);
    tree.set_identifier_name(name, "u64".into()).unwrap();
    for id in [tree.root, inner] {
        tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
    }
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"#type #type,distinct u64"
    );
    assert!(tree.expression_node_ids.is_empty());
}

#[test]
fn a_type_directive_flag_and_target_must_agree() {
    for drop_target in [true, false] {
        let mut tree = admitted_quote("#type *u8");
        let node = &mut tree.nodes[tree.root.0 as usize];
        node.presentation = crate::CodePresentation::Synthesized;
        if drop_target {
            node.child_edges.clear();
        } else {
            node.metadata = crate::CodeNodeData::for_kind(&Kind::TypeInstantiation);
        }
        assert_eq!(
            tree.validate(),
            Err(crate::CodeTreeError::InvalidTypeDirective(tree.root))
        );
    }
}

#[test]
fn a_type_directive_target_must_be_a_type_instantiation() {
    let mut tree = admitted_quote("#type *u8");
    let target = child(&tree, tree.root, Role::TypeDirectiveTarget);
    let ident = child(&tree, target, Role::TypePointerTo);
    tree.nodes[tree.root.0 as usize].child_edges[0].node = ident;
    assert_eq!(
        tree.validate(),
        Err(crate::CodeTreeError::InvalidTypeDirective(tree.root))
    );
}

#[test]
fn projected_statement_extents_do_not_hide_their_context_resets() {
    let (scope, _, capture) = lower_quote("{ if value == { case 1; #assert(x); } }");
    let resets = capture
        .stmt_ids()
        .filter(|&id| {
            matches!(
                capture.stmt(id),
                StmtView::Case { .. } | StmtView::Directive { .. }
            )
        })
        .map(|id| (LocalNode::Statement(id), jai_ir::ROOT_SYNTAX_CONTEXT))
        .collect::<Vec<_>>();
    assert_eq!(resets.len(), 2);
    let capture = capture.with_node_contexts(jai_ir::NodeCtxOverrides::new(resets).unwrap());
    let context = CodeSyntaxContextId(17);
    let tree = fragment_tree(scope, &capture, context).unwrap().unwrap();
    let case = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::Case)
        .unwrap();
    let body = child(&tree, case.id, Role::CaseThenBlock);
    let assertion = child(&tree, body, Role::BlockStatement(0));
    let expression = child(&tree, assertion, Role::DirectiveExpression);
    let actual = [case.id, body, assertion, expression]
        .map(|id| tree.node(id).unwrap().source.syntax_context().unwrap());
    let reset = CodeSyntaxContextId(0);
    assert_eq!(actual, [reset, context, reset, context]);
}

#[test]
fn admitted_context_values_and_quoted_operands_keep_their_lexical_slots() {
    let mut tree = admitted_quote(
        "{ push_context ctx { use(#exists(field, wait), #char \"x\", #file, #line, #this, #code `field); } }",
    );
    let push = child(&tree, tree.root, Role::BlockStatement(0));
    let ctx = child(&tree, push, Role::PushContextValue);
    let block = child(&tree, push, Role::PushContextBlock);
    let call = child(&tree, block, Role::BlockStatement(0));
    let [exists, character, code] =
        [0, 1, 5].map(|i| child(&tree, call, Role::CallArgumentExpression(i)));
    let query = child(&tree, exists, Role::DirectiveExistsQueryExpression);
    let wait = child(&tree, exists, Role::DirectiveExistsSyncExpression);
    let name = child(&tree, code, Role::DirectiveExpression);
    assert_eq!(tree.node_text(name).unwrap(), "`field");
    assert_eq!(
        tree.render_bytes(child(&tree, character, Role::DirectiveExpression))
            .unwrap(),
        b"\"x\""
    );
    tree.set_identifier_name(ctx, "local".into()).unwrap();
    tree.set_identifier_name(query, "item".into()).unwrap();
    tree.set_identifier_name(wait, "now".into()).unwrap();
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b" push_context local { use(#exists(item, now), #char \"x\", #file, #line, #this, #code `field); } ");
}

#[test]
fn deferred_bodies_keep_expression_order_between_siblings_and_inside_branches() {
    let mut tree = admitted_quote(
        "{ if ready { a :: () { first(); b :: () { return 7; } last(); } #run -> s32 { return 8; } done(); } }",
    );
    let names = tree
        .expression_node_ids
        .iter()
        .map(|&id| tree.render_bytes(id).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "ready", "first()", "first", "7", "last()", "last", "-> s32", "8", "done()", "done"
        ]
        .map(str::as_bytes)
    );
    let [nested, run] = [3, 7].map(|i| tree.expression_node_ids[i]);
    tree.set_literal_s64(nested, 42).unwrap();
    tree.set_literal_s64(run, 43).unwrap();
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b" if ready { a :: () { first(); b :: () { return 42; } last(); } #run -> s32 { return 43; } done(); } ");
}

#[test]
fn type_values_keep_the_signature_while_insert_expression_slots_are_indexed() {
    let tree = admitted_quote("#type (a: int) -> int");
    let target = child(&tree, tree.root, Role::TypeDirectiveTarget);
    let header = child(&tree, target, Role::TypeValuedExpression);
    let param = child(&tree, header, Role::ProcedureParameter(0));
    let result = child(&tree, header, Role::ProcedureReturn(0));
    assert_ne!(
        child(&tree, param, Role::DeclarationType),
        child(&tree, result, Role::DeclarationType)
    );
    assert_eq!(tree.expression_node_ids.as_slice(), &[tree.root]);
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"#type (a: int) -> int"
    );
    let tree = admitted_quote("#insert -> string { return emit(); }");
    let [ty, body] = [0, 1].map(|i| child(&tree, tree.root, Role::DirectiveInsertExpression(i)));
    assert_eq!(tree.expression_node_ids.as_slice(), &[tree.root, ty, body]);
    assert_eq!(tree.render_bytes(body).unwrap(), b"{ return emit(); }");
}

#[test]
fn named_signature_renames_only_the_outer_binder() {
    let mut tree = admitted_quote("{ Fn :: #type (Fn: int) -> int; }");
    let header = child(&tree, tree.root, Role::BlockMember(0));
    assert_eq!(tree.node(header).unwrap().kind, Kind::ProcedureHeader);
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" Fn :: #type (Fn: int) -> int; "
    );
    tree.set_declaration_name(header, "Callback".into())
        .unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" Callback :: #type (Fn: int) -> int; "
    );
}

#[test]
fn returning_a_braced_quote_keeps_the_terminator_and_next_statement() {
    let tree = admitted_quote("{ if ready { return #code { f(7); }; next(); } }");
    let branch = child(&tree, tree.root, Role::BlockStatement(0));
    let block = child(&tree, branch, Role::IfThenBlock);
    let [ret, terminator, next] = [0, 1, 2].map(|i| child(&tree, block, Role::BlockStatement(i)));
    assert_eq!(tree.render_bytes(ret).unwrap(), b"return #code { f(7); }");
    assert_eq!(tree.render_bytes(terminator).unwrap(), b";");
    assert_eq!(tree.render_bytes(next).unwrap(), b"next()");
}

#[test]
fn quoted_signature_edits_keep_directives_and_nested_bodies_in_source_order() {
    let mut tree = admitted_quote(
        "{ c :: #code { f :: (a: $T) -> T #expand #modify { return a == 5; } #modify { return a != 7; } { return a + 9; } }; }",
    );
    let declaration = child(&tree, tree.root, Role::BlockMember(0));
    let quote = child(&tree, declaration, Role::DeclarationExpression);
    let nested = child(&tree, quote, Role::DirectiveExpression);
    let header = child(&tree, nested, Role::BlockMember(0));
    let [first, second] = [0, 1].map(|i| {
        let modifier = child(&tree, header, Role::ProcedureHeaderModifyDirective(i));
        assert_eq!(
            tree.node(modifier).unwrap().kind,
            Kind::Directive(jai_parse::DirectiveKind::Modify)
        );
        child(&tree, modifier, Role::DirectiveBlock)
    });
    let body = child(&tree, header, Role::ProcedureHeaderBody);
    let runtime = child(&tree, body, Role::ProcedureBodyBlock);
    let literals = [first, second, runtime].map(|block| {
        let ret = child(&tree, block, Role::BlockStatement(0));
        let op = child(&tree, ret, Role::ReturnArgumentExpression(0));
        child(&tree, op, Role::BinaryRight)
    });
    let slots = tree
        .expression_node_ids
        .iter()
        .copied()
        .filter(|&id| tree.node(id).unwrap().kind == Kind::Literal)
        .collect::<Vec<_>>();
    assert_eq!(slots, literals);
    for (node, value) in literals.into_iter().zip([11, 13, 17]) {
        tree.set_literal_s64(node, value).unwrap();
    }
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b" c :: #code { f :: (a: $T) -> T #expand #modify { return a == 11; } #modify { return a != 13; } { return a + 17; } }; ");
}

#[test]
fn quoted_signature_keeps_body_after_bare_modify_and_an_arrow_return_editable() {
    for payload in [
        "f :: (x: $T) -> T #modify { return true; } { return x + 7; }",
        "f :: (x: int) => x + 7;",
    ] {
        let mut tree = admitted_quote(payload);
        let body = child(&tree, tree.root, Role::ProcedureHeaderBody);
        let block = child(&tree, body, Role::ProcedureBodyBlock);
        let ret = child(&tree, block, Role::BlockStatement(0));
        let op = child(&tree, ret, Role::ReturnArgumentExpression(0));
        let literal = child(&tree, op, Role::BinaryRight);
        tree.set_literal_s64(literal, 42).unwrap();
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            payload.replace('7', "42")
        );
    }
}

#[test]
fn quoted_signature_preserves_linkage_without_a_result_or_parameter() {
    let mut tree = admitted_quote("{ done :: () #foreign lib \"cleanup\"; }");
    let header = child(&tree, tree.root, Role::BlockMember(0));
    assert_eq!(
        tree.render_bytes(header).unwrap(),
        b"done :: () #foreign lib \"cleanup\";"
    );
    tree.set_declaration_name(header, "finish".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" finish :: () #foreign lib \"cleanup\"; "
    );
}

#[test]
fn quoted_signature_preserves_polymorphic_binder_and_type_application() {
    let mut tree =
        admitted_quote("{ f :: ($n: int, x: Pair($T, n)) -> T #expand { return x.first; } }");
    let header = child(&tree, tree.root, Role::BlockMember(0));
    let [n, x] = [0, 1].map(|i| child(&tree, header, Role::ProcedureParameter(i)));
    let ty = child(&tree, x, Role::DeclarationType);
    let call = child(&tree, ty, Role::TypeValuedExpression);
    let arg = child(&tree, call, Role::CallArgumentExpression(0));
    let ident = child(&tree, arg, Role::TypeValuedExpression);
    tree.set_identifier_name(ident, "Elem".into()).unwrap();
    tree.set_declaration_name(n, "count".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" f :: ($count: int, x: Pair($Elem, n)) -> T #expand { return x.first; } "
    );
}

#[test]
fn quoted_signature_keeps_stock_binders_and_backtick_defer() {
    for payload in [
        "f :: inline (a: [$N]float64) -> [N]float64 #modify { return N == 3; } { result: [N]float64 = ---; return result; }",
        "f :: (using a: Foo) -> int #expand { return 7; }",
        "f :: (context: *#Context, remove: u32) -> s32 #foreign;",
    ] {
        let tree = admitted_quote(payload);
        assert_eq!(tree.render_node(tree.root).unwrap(), payload);
    }
    let tree = admitted_quote("{ f :: () #expand { mark := get_mark(); `defer restore(mark); } }");
    let header = child(&tree, tree.root, Role::BlockMember(0));
    let body = child(&tree, header, Role::ProcedureHeaderBody);
    let block = child(&tree, body, Role::ProcedureBodyBlock);
    let local = child(&tree, block, Role::BlockStatement(0));
    let defer = child(&tree, block, Role::BlockStatement(1));
    assert!(
        tree.node(local)
            .unwrap()
            .flags
            .contains(crate::CodeNodeFlags::ALLOWED_BY_CONTEXT)
    );
    assert_eq!(tree.node(defer).unwrap().kind, Kind::Defer);
    assert_eq!(tree.render_bytes(defer).unwrap(), b"`defer restore(mark);");
}

#[test]
fn admitted_type_applications_separate_operands_from_labels_and_type_queries() {
    let mut tree = admitted_quote("{ v: Pair($T, count = n + 7, Item = type_of(x)) @Tag(7); }");
    let decl = child(&tree, tree.root, Role::BlockStatement(0));
    let ty = child(&tree, decl, Role::DeclarationType);
    let call = child(&tree, ty, Role::TypeValuedExpression);
    let [poly, sum, item] = [0, 1, 2].map(|i| child(&tree, call, Role::CallArgumentExpression(i)));
    let label = child(&tree, call, Role::CallArgumentName(1));
    let query = child(&tree, item, Role::TypeValuedExpression);
    let x = child(&tree, query, Role::ExpressionQueryOperand);
    let n = child(&tree, sum, Role::BinaryLeft);
    let seven = child(&tree, sum, Role::BinaryRight);
    assert_eq!(tree.expression_node_ids, [sum, n, seven, x]);
    assert_eq!(tree.render_bytes(poly).unwrap(), b"$T");
    tree.set_identifier_name(x, "sample".into()).unwrap();
    tree.set_identifier_name(label, "len".into()).unwrap();
    tree.set_literal_s64(seven, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" v: Pair($T, len = n + 42, Item = type_of(sample)) @Tag(7); "
    );
}

#[test]
fn admitted_type_notes_survive_both_named_and_bare_aggregate_quotes() {
    let bare = "Foo :: struct(T: Type @Arg(7)) @First(7) { item: T @Field(7); } @Last(7)";
    for payload in [
        bare.to_owned(),
        format!("{{ {bare} }}"),
        format!("{{ x := #code {bare}; }}"),
    ] {
        let tree = admitted_quote(&payload);
        let notes = tree
            .preorder()
            .unwrap()
            .into_iter()
            .filter_map(|h| {
                let node = tree.node(h.node).unwrap();
                (node.kind == Kind::Note).then(|| node.note_source_spelling().unwrap())
            })
            .collect::<Vec<_>>();
        assert_eq!(notes, ["@Arg(7)", "@First(7)", "@Field(7)", "@Last(7)"]);
        assert_eq!(
            tree.render_node(tree.root).unwrap().trim(),
            payload.trim_matches(['{', '}']).trim()
        );
    }
    let tree = admitted_quote("{ handler: (x: int @Arg(7)) -> (value: int @Res(7)); }");
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" handler: (x: int @Arg(7)) -> (value: int @Res(7)); "
    );
}

#[test]
fn admitted_type_predicates_and_non_block_modifiers_keep_different_roles() {
    let mut tree = admitted_quote(
        "{ Foo :: struct(T: Type) @First #modify { return valid(T, 7); } { item: T; } @Last }",
    );
    let aggregate = child(&tree, tree.root, Role::BlockMember(0));
    let modifier = child(&tree, aggregate, Role::StructModifyDirective(0));
    let block = child(&tree, modifier, Role::DirectiveBlock);
    let ret = child(&tree, block, Role::BlockStatement(0));
    let call = child(&tree, ret, Role::ReturnArgumentExpression(0));
    let arg = child(&tree, call, Role::CallArgumentExpression(1));
    tree.set_literal_s64(arg, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" Foo :: struct(T: Type) @First #modify { return valid(T, 42); } { item: T; } @Last "
    );
    // Removing the predicate forces synthesis. The member exposes a single
    // ordered note list, but only @First belongs to its type operand.
    let mut edges = tree.node(aggregate).unwrap().child_edges.clone();
    edges.retain(|edge| edge.node != modifier);
    tree.set_child_edges(aggregate, edges).unwrap();
    let rendered = tree.render_bytes(aggregate).unwrap();
    assert_eq!(
        rendered,
        b"Foo :: struct (T: Type) @First { item: T; } @Last"
    );

    // Requoting the synthesized member as a bare definition splits the owners.
    let bare = admitted_quote(std::str::from_utf8(&rendered).unwrap());
    let ty = child(&bare, bare.root, Role::DeclarationType);
    let value = child(&bare, ty, Role::TypeValuedExpression);
    for (owner, role, extra, spelling) in [
        (value, Role::StructNote(0), Role::StructNote(1), "@First"),
        (
            bare.root,
            Role::DeclarationNote(0),
            Role::DeclarationNote(1),
            "@Last",
        ),
    ] {
        let note = child(&bare, owner, role);
        assert_eq!(
            bare.node(note).unwrap().note_source_spelling().unwrap(),
            spelling
        );
        assert!(bare.node(owner).unwrap().child(extra).is_none());
    }

    let tree = admitted_quote("f :: (x: $T) -> T #modify gate(T) { return x; }");
    let header = tree.node(tree.root).unwrap();
    assert!(
        header
            .child(Role::ProcedureHeaderModifyDirective(0))
            .is_none()
    );
    assert!(header.child(Role::ProcedureHeaderBody).is_some());
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"f :: (x: $T) -> T #modify gate(T) { return x; }"
    );
}

#[test]
fn admitted_type_operator_names_own_the_complete_binder() {
    let mut tree =
        admitted_quote("{ operator /* slot */ [] :: (a: T, i: int) -> T { return a; } }");
    let header = child(&tree, tree.root, Role::BlockMember(0));
    assert_eq!(tree.node_text(header).unwrap(), "operator[]");
    assert_eq!(
        tree.render_bytes(header).unwrap(),
        b"operator /* slot */ [] :: (a: T, i: int) -> T { return a; }"
    );
    tree.set_declaration_name(header, "at".into()).unwrap();
    assert_eq!(
        tree.render_bytes(header).unwrap(),
        b"at :: (a: T, i: int) -> T { return a; }"
    );
}

#[test]
fn a_quoted_call_owns_its_modifier_but_the_callee_owns_its_name() {
    for (source, name, edited) in [
        ("inline(f(3))", "inline", "compute(f(3))"),
        (
            "no_inline /* keep */ f(3)",
            "f",
            "no_inline /* keep */ compute(3)",
        ),
    ] {
        let mut tree = admitted_quote(source);
        let callee = child(&tree, tree.root, Role::CallProcedureExpression);
        assert_eq!(tree.render_bytes(callee).unwrap(), name.as_bytes());
        tree.set_identifier_name(callee, "compute".into()).unwrap();
        assert_eq!(tree.render_bytes(tree.root).unwrap(), edited.as_bytes());
    }
}

#[test]
fn admitted_type_member_queries_mix_with_call_and_array_type_slots() {
    let mut tree = admitted_quote(
        "{ f :: (#discard x: type_of(v).Item) -> int { return inline calc(size_of([..]*T), 7); } }",
    );
    let slots = tree
        .expression_node_ids
        .iter()
        .map(|&id| tree.render_node(id).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(slots, [
        "v",
        "inline calc(size_of([..]*T), 7)",
        "calc",
        "size_of([..]*T)",
        "[..]*T",
        "7"
    ]);
    let [base, callee] = [0, 2].map(|i| tree.expression_node_ids[i]);
    tree.set_identifier_name(base, "owner".into()).unwrap();
    tree.set_identifier_name(callee, "compute".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" f :: (#discard x: type_of(owner).Item) -> int { return inline compute(size_of([..]*T), 7); } "
    );
}

#[test]
fn admitted_adjacent_strings_are_one_literal_even_inside_a_deferred_body() {
    let mut tree = admitted_quote(r#"{ f :: () { print(("hello " /* gap */ "\xff"), 7); } }"#);
    let [_, _, string, number] = tree.expression_node_ids[..] else {
        panic!("expected one slot per argument")
    };
    assert_eq!(
        tree.node(string).unwrap().literal,
        Some(crate::CodeLiteralValue::String(b"hello \xff".to_vec()))
    );
    assert_eq!(
        tree.render_bytes(string).unwrap(),
        br#"("hello " /* gap */ "\xff")"#
    );
    tree.set_literal_string(string, b"world".to_vec()).unwrap();
    tree.set_literal_s64(number, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#" f :: () { print(("world"), 42); } "#
    );
}

#[test]
fn admitted_import_initializer_is_an_opaque_expression_not_a_new_path_literal() {
    let mut tree = admitted_quote(r#"{ f :: () { Lib :: #import "Basic"; Lib.print(7); } }"#);
    let import = tree.expression_node_ids[0];
    assert_eq!(tree.render_bytes(import).unwrap(), br#"#import "Basic""#);
    assert_eq!(tree.node(import).unwrap().kind, Kind::Extension {
        tag: "expr::Opaque".into()
    });
    let arg = child(
        &tree,
        tree.expression_node_ids[1],
        Role::CallArgumentExpression(0),
    );
    tree.set_literal_s64(arg, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#" f :: () { Lib :: #import "Basic"; Lib.print(42); } "#
    );
}

#[test]
fn admitted_block_keeps_prefix_siblings_outside_the_renamed_procedure() {
    let mut tree = admitted_quote("{ x := 1; #no_context f :: () {} #runtime_support g :: () {} }");
    let header = child(&tree, tree.root, Role::BlockMember(1));
    let prefix = child(&tree, tree.root, Role::BlockStatement(2));
    assert_eq!(tree.render_bytes(prefix).unwrap(), b"#runtime_support");
    assert_eq!(tree.render_bytes(header).unwrap(), b"g :: () {}");
    tree.set_declaration_name(header, "h".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" x := 1; #no_context f :: () {} #runtime_support h :: () {} "
    );
}

#[test]
fn admitted_bare_assembly_exposes_the_asm_node() {
    let tree = admitted_quote("#asm { nop; }");
    assert_eq!(tree.node(tree.root).unwrap().kind, Kind::Assembly);
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b"#asm { nop; }");
}

#[test]
fn admitted_pointer_array_literal_keeps_the_type_separate_from_the_element() {
    let mut tree = admitted_quote("{ f :: () { roots := (*Declaration).[*argument]; } }");
    let literal = tree.expression_node_ids[0];
    let ty = child(&tree, literal, Role::ArrayLiteralElementType);
    let name = child(&tree, ty, Role::TypePointerTo);
    tree.set_identifier_name(name, "Other".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" f :: () { roots := (*Other).[*argument]; } "
    );
}

#[test]
fn admitted_module_statements_keep_paths_and_editable_arguments() {
    let mut tree =
        admitted_quote(r#"{ #import,dir,unshared "pkg"(Amount = 7)(); #load "thing.jai"; }"#);
    let import = child(&tree, tree.root, Role::BlockStatement(0));
    let load = child(&tree, tree.root, Role::BlockStatement(1));
    assert!(
        matches!(&tree.node(import).unwrap().metadata,crate::CodeNodeData::DirectiveImport{name,flags,import_type:crate::CodeProvidedImportType::PathToDirectory} if name == b"pkg" && *flags == crate::CodeDirectiveImportFlags::UNSHARED)
    );
    assert!(
        matches!(&tree.node(load).unwrap().metadata,crate::CodeNodeData::DirectiveLoad{short_name,fully_pathed_filename,loaded_string,..} if short_name==b"thing.jai" && fully_pathed_filename.is_empty() && loaded_string.is_empty())
    );
    let path = child(&tree, load, Role::DirectivePathExpression(0));
    let instance = child(&tree, import, Role::DirectiveModuleParameters);
    let program = child(&tree, import, Role::DirectiveProgramParameters);
    assert!(tree.arguments(program).unwrap().is_empty());
    let label = child(&tree, instance, Role::CallArgumentName(0));
    let value = child(&tree, instance, Role::CallArgumentExpression(0));
    assert_eq!(tree.expression_node_ids, [
        child(&tree, import, Role::DirectivePathExpression(0)),
        value,
        path
    ]);
    tree.set_identifier_name(label, "Count".into()).unwrap();
    tree.set_literal_s64(value, 42).unwrap();
    tree.set_literal_string(path, b"other.jai".to_vec())
        .unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#" #import,dir,unshared "pkg"(Count = 42)(); #load "other.jai"; "#
    );
}

#[test]
fn admitted_while_label_belongs_to_the_condition_assignment() {
    let mut tree = admitted_quote("{ while loop := 7 > 2 { break loop; } }");
    let wh = child(&tree, tree.root, Role::BlockStatement(0));
    let assignment = child(&tree, wh, Role::WhileCondition);
    let binder = child(&tree, assignment, Role::BinaryLeft);
    let condition = child(&tree, assignment, Role::BinaryRight);
    assert_eq!(tree.render_bytes(binder).unwrap(), b"loop");
    let seven = child(&tree, condition, Role::BinaryLeft);
    tree.set_literal_s64(seven, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" while loop := 42 > 2 { break loop; } "
    );
}

#[test]
fn admitted_alignment_belongs_to_the_declaration_not_a_following_field() {
    let mut tree = admitted_quote(
        "{ T :: struct { a: int = 7 #align 8; #align 4 b: u32; c,d: int #align 16; } }",
    );
    let structure = child(&tree, tree.root, Role::BlockMember(0));
    let fields = child(&tree, structure, Role::StructDeclarationBlock);
    let [a, b, pair] = [0, 1, 2].map(|i| child(&tree, fields, Role::BlockMember(i)));
    let seven = child(&tree, a, Role::DeclarationExpression);
    let alignment = child(&tree, pair, Role::DeclarationAlignment);
    tree.set_literal_s64(seven, 42).unwrap();
    tree.set_declaration_name(b, "other".into()).unwrap();
    tree.set_literal_s64(alignment, 32).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b" T :: struct { a: int = 42 #align 8; #align 4 other: u32; c,d: int #align 32; } "
    );
}

#[test]
fn unsupported_query_tag_does_not_invent_syntax() {
    let mut tree = admitted_quote("type_of(7)");
    let root = tree.root;
    let node = &mut tree.nodes[root.0 as usize];
    assert_eq!(node.kind, Kind::ExpressionQuery);
    node.metadata = crate::CodeNodeData::Query { kind: u32::MAX };
    node.presentation = CodePresentation::Synthesized;
    assert_eq!(
        tree.render_bytes(root),
        Err(crate::CodeTreeError::InvalidQueryKind(root))
    );
}

#[test]
fn type_query_values_keep_their_expression_occurrence() {
    for (source, operand) in [
        ("size_of(x)", "x"),
        ("size_of(f())", "f()"),
        ("size_of(3+4)", "3+4"),
        ("size_of(v = 17)", "17"),
    ] {
        let tree = admitted_quote(source);
        let ty = child(&tree, tree.root, Role::TypeQueryOperand);
        assert_eq!(tree.node(ty).unwrap().kind, Kind::TypeInstantiation);
        let value = child(&tree, ty, Role::TypeValuedExpression);
        assert!(tree.expression_node_ids.contains(&value));
        assert_eq!(tree.render_node(value).unwrap(), operand);
        assert_eq!(tree.render_node(tree.root).unwrap(), source);
    }
    for source in [
        "align_of(u8)",
        "foo.type_of(7)",
        "foo.code_of(x)",
        "sample(7)",
        "type_of(a, b)",
    ] {
        let tree = admitted_quote(source);
        assert_eq!(tree.node(tree.root).unwrap().kind, Kind::ProcedureCall);
    }
}
