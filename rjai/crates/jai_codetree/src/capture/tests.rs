use std::sync::Arc;

use jai_base::{FileId, TextRange, UnitId};
use jai_ir::{ExprView, Fragment, FragmentOrigin, FragmentRoot, IrFile};
use jai_parse::{NodeView as V, OwnedParsed, TokenKind as K};

use crate::test_support::{ConditionalView, assert_conditional_chains};
use crate::{
    AuthoredSyntax, CodeChildRole, CodeClassification, CodeLiteralValue, CodeNodeFlags,
    CodeNodeKind, CodeSyntaxContextId, CodeTree, MacroIteratorSlot, ScopeRef,
};

fn scope(unit: UnitId, file: FileId) -> ScopeRef {
    ScopeRef {
        source: unit.into(),
        file,
        scope: 0,
    }
}

fn quote_payload(fragment: &Fragment) -> Fragment {
    let mut quotes = fragment
        .expr_ids()
        .filter_map(|id| match fragment.expr(id) {
            ExprView::Quoted { syntax } => Some(syntax),
            _ => None,
        });
    let syntax = quotes.next().expect("parser-owned Code capture");
    assert!(
        quotes.next().is_none(),
        "only the outer capture is reachable"
    );
    fragment
        .lower_quote(syntax)
        .expect("authored quote payload")
}

fn first_capture_tree(
    unit: UnitId,
    file: FileId,
    source: &[u8],
    syntax_context: CodeSyntaxContextId,
) -> Result<CodeTree, crate::CaptureError> {
    let (fragment, diagnostics) = if source.starts_with(b"#code") {
        Fragment::parse_generated_expression(file, source.into(), FragmentOrigin::Authored)
    } else {
        Fragment::parse_generated_statements(file, source.into(), FragmentOrigin::Authored)
    };
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let payload = quote_payload(&fragment);
    Ok(
        crate::fragment_tree(scope(unit, file), &payload, syntax_context)?
            .expect("capture Code tree"),
    )
}

fn parsed_file(file: FileId, source: &[u8]) -> Arc<OwnedParsed> {
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.into()));
    assert!(
        parsed.lex_diagnostics().is_empty(),
        "{:?}",
        parsed.lex_diagnostics()
    );
    assert!(
        parsed.tree.diagnostics().is_empty(),
        "{:?}",
        parsed.tree.diagnostics()
    );
    parsed
}

fn macro_tree(
    unit: UnitId,
    parsed: &Arc<OwnedParsed>,
    name: &str,
    context: CodeSyntaxContextId,
) -> CodeTree {
    let procedure = parsed
        .tree
        .file_items()
        .unwrap()
        .find_map(|item| {
            let V::Declaration { declaration, .. } = parsed.tree.node(item) else {
                return None;
            };
            let V::Name { token, .. } = parsed
                .tree
                .node(parsed.tree.list(declaration.targets).next()?)
            else {
                return None;
            };
            if parsed.tokens.identifier_text(&parsed.source, token)? != name {
                return None;
            }
            parsed.tree.list(declaration.values).next()
        })
        .expect("macro declaration");
    crate::project_macro_body(unit, parsed, procedure, context)
        .expect("macro body projection")
        .expect("braced macro body")
}

#[test]
fn scope_directives_retain_their_scope_type() {
    jai_base::run_on_compiler_stack(|| {
        let tree = first_capture_tree(
            UnitId(715),
            FileId(75),
            b"#code { #scope_export; #scope_file; #scope_module; }",
            CodeSyntaxContextId(0),
        )
        .expect("scope directive Code capture");
        let scopes = tree
            .nodes
            .iter()
            .filter_map(|node| {
                node.metadata
                    .field(crate::CodeNodeField::DirectiveScopeType)
            })
            .collect::<Vec<_>>();
        assert_eq!(scopes, vec![
            crate::CodeNodeDataValue::Integer(0),
            crate::CodeNodeDataValue::Integer(1),
            crate::CodeNodeDataValue::Integer(2),
        ]);
    });
}

#[test]
fn loop_controls_retain_written_targets_and_omit_unwritten_targets() {
    jai_base::run_on_compiler_stack(|| {
        let mut tree = first_capture_tree(
            UnitId(714),
            FileId(74),
            b"#code { for outer: 0..2 { break outer; continue outer; remove outer; break; } }",
            CodeSyntaxContextId(0),
        )
        .expect("loop-control Code capture");
        for kind in [
            CodeNodeKind::Break,
            CodeNodeKind::Continue,
            CodeNodeKind::Remove,
        ] {
            let nodes = tree
                .nodes
                .iter()
                .filter(|node| node.kind == kind)
                .collect::<Vec<_>>();
            let target = nodes
                .iter()
                .find_map(|node| node.child(CodeChildRole::LoopControlTarget))
                .expect("written target");
            assert_eq!(tree.nodes[target.0 as usize].text.as_deref(), Some("outer"));
            let named = nodes
                .iter()
                .find(|node| node.child(CodeChildRole::LoopControlTarget) == Some(target))
                .unwrap();
            assert_eq!(
                tree.loop_control_target(named.id).unwrap(),
                crate::CodeLoopControlTarget::Named(&tree.nodes[target.0 as usize])
            );
            if kind == CodeNodeKind::Break {
                let nearest = nodes
                    .iter()
                    .find(|node| node.child(CodeChildRole::LoopControlTarget).is_none())
                    .unwrap();
                assert_eq!(
                    tree.loop_control_target(nearest.id).unwrap(),
                    crate::CodeLoopControlTarget::Nearest
                );
            }
        }
        let named_break = tree
            .nodes
            .iter()
            .find(|node| {
                node.kind == CodeNodeKind::Break
                    && node.child(CodeChildRole::LoopControlTarget).is_some()
            })
            .unwrap()
            .id;
        let target = tree.nodes[named_break.0 as usize]
            .child(CodeChildRole::LoopControlTarget)
            .unwrap();
        tree.nodes[target.0 as usize].text = Some("renamed".into());
        tree.nodes[target.0 as usize].presentation = crate::CodePresentation::Synthesized;
        tree.nodes[named_break.0 as usize].presentation = crate::CodePresentation::Synthesized;
        assert_eq!(tree.render_node(named_break).unwrap(), "break renamed");
        tree.nodes[target.0 as usize].kind = CodeNodeKind::Literal;
        assert!(matches!(
            tree.loop_control_target(named_break),
            Err(crate::CodeTreeError::WrongNodeKind {
                node,
                expected: CodeNodeKind::Ident,
                actual: CodeNodeKind::Literal,
            }) if node == target
        ));
    });
}

#[test]
fn inline_asm_code_capture_projects_the_asm_kind() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code #asm { nop; }";
        let tree = first_capture_tree(UnitId(713), FileId(73), source, CodeSyntaxContextId(0))
            .expect("inline asm Code capture");
        assert_eq!(
            tree.nodes[tree.root.0 as usize].kind,
            CodeNodeKind::Assembly
        );
        assert_eq!(
            tree.nodes[tree.root.0 as usize]
                .kind
                .jai_code_node_kind_name(),
            "ASM"
        );
    });
}

fn source_using_tree(source: &[u8]) -> (crate::CodeTree, crate::CodeNodeId) {
    let parsed = parsed_file(FileId(71), source);
    let tree = crate::project_source_code(UnitId(710), &parsed, b"using-filters.jai")
        .unwrap()
        .expect("source CodeTree must retain every using modifier child");
    let using = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::Using)
        .expect("projected using node")
        .id;
    (tree, using)
}

fn assert_source_using_projection(source: &[u8], expected_filters: &[u32]) {
    let (tree, using) = source_using_tree(source);
    let using = &tree.nodes[using.0 as usize];
    assert!(using.child(CodeChildRole::UsingExpression).is_some());
    let filter_indices = using
        .child_edges
        .iter()
        .filter_map(|edge| match edge.role {
            CodeChildRole::UsingFilter(index) => Some(index),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(filter_indices, expected_filters);
}

fn caller_tree(fragment: &Fragment, context: CodeSyntaxContextId) -> CodeTree {
    let root = fragment
        .expr_ids()
        .find(|&id| matches!(fragment.expr(id), ExprView::Call { .. }))
        .expect("caller expression");
    let call = fragment
        .subfragment(FragmentRoot::Expression(root))
        .unwrap();
    crate::fragment_tree(scope(UnitId(70), fragment.file()), &call, context)
        .unwrap()
        .unwrap()
}

#[test]
fn caller_capture_retains_the_original_expression_correspondence() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { result := foo(argument); }";
        let parsed = parsed_file(FileId(7), source);
        let (call, argument) = parsed
            .tree
            .nodes()
            .find_map(|(id, node)| match node {
                V::Call { arguments, .. } => Some((id, parsed.tree.list(arguments).next()?)),
                _ => None,
            })
            .unwrap();
        let file = IrFile::parse(parsed.file, parsed.source.clone());
        let (main, _) = file.outline().declarations().next().unwrap();
        let body = file.lower_procedure_body(main).unwrap();
        let tree = caller_tree(&body, CodeSyntaxContextId(0));
        assert_eq!(tree.render_node(tree.root).unwrap(), "foo(argument)");
        assert_eq!(tree.source.as_ptr(), parsed.source.as_ptr());
        let projected = crate::project_source_code(UnitId(70), &parsed, b"caller.jai")
            .unwrap()
            .unwrap();
        let retained = projected
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::ProcedureCall)
            .unwrap()
            .id;
        for (detached, attached, expected) in [
            (tree.root, retained, call),
            (
                tree.arguments(tree.root).unwrap()[0].expression,
                projected.arguments(retained).unwrap()[0].expression,
                argument,
            ),
        ] {
            assert_eq!(retained_node(&projected, attached, &parsed), expected);
            assert_eq!(
                tree.source_location(detached).unwrap().range,
                parsed.tree.span(expected)
            );
            assert!(tree.authored_occurrence(detached).is_none());
        }
    });
}

#[test]
fn grouped_caller_leaves_edit_the_token_inside_the_original_gaps() {
    let source = b"result := f((mark) & ((/*mask*/0x1f_ffff)), (\"ok\"))";
    let (fragment, diagnostics) = Fragment::parse_generated_statements(
        FileId(7),
        source.as_slice().into(),
        FragmentOrigin::Authored,
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut tree = caller_tree(&fragment, CodeSyntaxContextId(0));
    assert_eq!(
        tree.source_location(tree.root).unwrap().range,
        TextRange::new(10, source.len())
    );
    let call = tree.node(tree.root).unwrap();
    let mask = tree
        .node(
            call.child(CodeChildRole::CallArgumentExpression(0))
                .unwrap(),
        )
        .unwrap();
    let name = mask.child(CodeChildRole::BinaryLeft).unwrap();
    let number = mask.child(CodeChildRole::BinaryRight).unwrap();
    let string = call
        .child(CodeChildRole::CallArgumentExpression(1))
        .unwrap();
    assert!(matches!(
        tree.node(number).unwrap().literal,
        Some(CodeLiteralValue::Number {
            s64: Some(0x1F_FFFF),
            ..
        })
    ));
    assert_eq!(tree.node(name).unwrap().text.as_deref(), Some("mark"));
    assert_eq!(
        tree.node(string).unwrap().literal,
        Some(CodeLiteralValue::String(b"ok".to_vec()))
    );
    tree.set_literal_s64(number, 42).unwrap();
    tree.set_identifier_name(name, "bits".into()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        b"f((bits) & ((/*mask*/42)), (\"ok\"))"
    );
}

#[test]
fn expression_projection_is_valid_and_lossless() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"foo(1 + 2)";
        let (expression, diagnostics) = Fragment::parse_generated_expression(
            FileId(7),
            source.as_slice().into(),
            FragmentOrigin::Authored,
        );
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        let tree = crate::fragment_tree(
            scope(UnitId(70), FileId(7)),
            &expression,
            CodeSyntaxContextId(3),
        )
        .unwrap()
        .unwrap();
        tree.validate().unwrap();
        assert_eq!(
            tree.nodes[tree.root.0 as usize]
                .source
                .location()
                .unwrap()
                .owner,
            jai_base::SourceOwnerIdentity::Instance(UnitId(70))
        );
        assert_eq!(
            tree.nodes[tree.root.0 as usize]
                .source
                .location()
                .unwrap()
                .file,
            FileId(7)
        );
        assert_eq!(
            tree.nodes[tree.root.0 as usize].kind,
            CodeNodeKind::ProcedureCall
        );
        assert_eq!(
            tree.nodes[tree.root.0 as usize].text.as_deref(),
            Some("foo(1 + 2)")
        );
        assert_eq!(
            tree.nodes[1].source.syntax_context(),
            Some(CodeSyntaxContextId(3))
        );
    });
}

#[test]
fn source_code_tree_projects_enum_using_except_filter_names() {
    jai_base::run_on_compiler_stack(|| {
        assert_source_using_projection(
            b"Base :: enum { A; B; }\nE :: enum { using,except(A, B) Base; }\n",
            &[0],
        );
    });
}

#[test]
fn source_code_tree_projects_enum_using_only_filter_names() {
    jai_base::run_on_compiler_stack(|| {
        assert_source_using_projection(
            b"Base :: enum { A; B; }\nE :: enum { using,only(A, B) Base; }\n",
            &[0],
        );
    });
}

#[test]
fn source_code_tree_projects_enum_using_map_callback() {
    jai_base::run_on_compiler_stack(|| {
        assert_source_using_projection(
            b"Base :: enum { A; }\nrename :: (names: [] string) {}\nE :: enum { using,map(rename) Base; }\n",
            &[0],
        );
    });
}

#[test]
fn source_code_tree_projects_ordered_using_modifier_children() {
    jai_base::run_on_compiler_stack(|| {
        assert_source_using_projection(
            b"Base :: enum { A; B; }\nrename :: (names: [] string) {}\nE :: enum { using,except(A, B),only(A, B),map(rename) Base; }\n",
            &[0, 1, 2],
        );
    });
}

#[test]
fn source_code_tree_projects_struct_using_statement() {
    jai_base::run_on_compiler_stack(|| {
        let (tree, using) = source_using_tree(
            b"Base :: struct { a, b: s32; }\nE :: struct { using,except(a, b),only(a, b),map(rename) Base; }\n",
        );
        assert_eq!(tree.nodes[using.0 as usize].kind, CodeNodeKind::Using);
    });
}

#[test]
fn source_code_tree_rejects_gapped_using_filter_indices() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Base :: enum { A; }\nE :: enum { using,except(A) Base; }\n";
        let (mut tree, using) = source_using_tree(source);
        let edge = tree.nodes[using.0 as usize]
            .child_edges
            .iter_mut()
            .find(|edge| edge.role == CodeChildRole::UsingFilter(0))
            .expect("one indexed using filter");
        edge.role = CodeChildRole::UsingFilter(1);
        assert_eq!(
            tree.validate(),
            Err(crate::CodeTreeError::IndexedChildRoleMismatch {
                parent: using,
                expected: CodeChildRole::UsingFilter(0),
                actual: CodeChildRole::UsingFilter(1),
            })
        );
    });
}

#[test]
fn hash_table_for_expansion_remove_insertion_projects_code_tree() {
    jai_base::run_on_compiler_stack(|| {
        let source = include_bytes!("../../../../modules/Hash_Table/module.jai");
        let parsed = parsed_file(FileId(71), source);
        let tree = macro_tree(
            UnitId(711),
            &parsed,
            "for_expansion",
            CodeSyntaxContextId(0),
        );
        tree.validate()
            .expect("Hash_Table for_expansion CodeTree must be valid");
        let insert =
            tree.nodes
                .iter()
                .find(|node| {
                    node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Insert)
                        && node.child_edges.iter().any(|edge| {
                            edge.role == CodeChildRole::DirectiveInsertRemoveReplacement
                        })
                })
                .expect("for_expansion #insert");
        assert!(
            insert
                .child_edges
                .iter()
                .any(|edge| edge.role == CodeChildRole::DirectiveInsertRemoveReplacement),
            "the parser-owned remove replacement must reach CodeTree"
        );
        assert!(
            insert
                .child_edges
                .iter()
                .any(|edge| edge.role == CodeChildRole::DirectiveInsertExpression(0)),
            "the parser-owned inserted expression must reach CodeTree"
        );
    });
}

#[test]
fn insert_generator_type_and_body_keep_their_parser_owned_code_roles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"generate :: () #expand { #insert -> string { return \"x\"; } }";
        let parsed = parsed_file(FileId(72), source);
        let tree = macro_tree(UnitId(712), &parsed, "generate", CodeSyntaxContextId(0));
        tree.validate()
            .expect("generator CodeTree must retain valid option roles");
        let insert = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Insert))
            .expect("#insert generator");
        let generator_type = insert
            .child(CodeChildRole::DirectiveInsertExpression(0))
            .expect("the generator's written type uses the expression slot");
        let generator_body = insert
            .child(CodeChildRole::DirectiveInsertExpansion)
            .expect("the generator body uses the expansion slot");
        assert_eq!(
            tree.nodes[generator_type.0 as usize].kind,
            CodeNodeKind::Ident,
            "insert node {insert:?}; expression child {:?}",
            tree.nodes[generator_type.0 as usize]
        );
        assert_eq!(
            tree.nodes[generator_type.0 as usize].text.as_deref(),
            Some("string")
        );
        assert_eq!(
            tree.nodes[generator_body.0 as usize].kind,
            CodeNodeKind::Aggregate
        );
    });
}

#[test]
fn opaque_run_initializer_keeps_its_parser_owned_body_role() {
    jai_base::run_on_compiler_stack(|| {
        let source =
            b"inspect :: () #expand { result :: #run -> bool { return true; } return result; }";
        let parsed = parsed_file(FileId(70), source);
        let tree = macro_tree(UnitId(700), &parsed, "inspect", CodeSyntaxContextId(0));
        tree.validate().unwrap();

        let declaration = tree.nodes[tree.root.0 as usize]
            .child(CodeChildRole::BlockStatement(0))
            .expect("local declaration");
        let run = tree.nodes[declaration.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("the declaration initializer");
        assert_eq!(
            tree.nodes[run.0 as usize].kind,
            CodeNodeKind::Directive(jai_parse::DirectiveKind::Run)
        );
        let procedure = tree.nodes[run.0 as usize]
            .child(CodeChildRole::DirectiveProcedure)
            .expect("#run procedure body");
        assert_eq!(tree.nodes[procedure.0 as usize].kind, CodeNodeKind::Block);
    });
}

#[test]
fn dot_array_literals_project_as_array_literals() {
    jai_base::run_on_compiler_stack(|| {
        let source = b".[]";
        let tree = crate::test_fixtures::expression(UnitId(701), FileId(70), source);
        tree.validate().unwrap();
        assert_eq!(tree.nodes[tree.root.0 as usize].kind, CodeNodeKind::Literal);
        assert_eq!(
            tree.nodes[tree.root.0 as usize].literal,
            Some(CodeLiteralValue::ArrayLiteral)
        );
    });
}

#[test]
fn typed_array_literal_projects_its_element_type() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"[2]s32.[1, 2]";
        let tree = crate::test_fixtures::expression(UnitId(702), FileId(70), source);
        tree.validate().unwrap();

        let literal = &tree.nodes[tree.root.0 as usize];
        assert_eq!(literal.literal, Some(CodeLiteralValue::ArrayLiteral));
        let element_type = literal
            .child(crate::CodeChildRole::ArrayLiteralElementType)
            .expect("array literal element type");
        let element_type = &tree.nodes[element_type.0 as usize];
        assert_eq!(element_type.kind, CodeNodeKind::TypeInstantiation);
        assert_eq!(element_type.text.as_deref(), Some("s32"));
        assert!(
            element_type
                .child(crate::CodeChildRole::TypeValuedExpression)
                .is_some()
        );
        assert!(
            element_type
                .child(crate::CodeChildRole::TypeArrayDimension)
                .is_none()
        );
    });
}

#[test]
fn call_argument_names_use_parser_equals_tokens() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"outer(first = 1, 2, nested(value == 3), last = inner(named = 4))";
        let tree = crate::test_fixtures::expression(UnitId(71), FileId(7), source);
        let arguments = tree.arguments(tree.root).unwrap();
        assert_eq!(arguments.len(), 4);
        assert!(arguments[0].name.is_some());
        assert_eq!(arguments[1].name, None);
        assert_eq!(
            arguments[2].name, None,
            "comparison must not become a named argument"
        );
        assert!(arguments[3].name.is_some());
        let nested = tree.arguments(arguments[2].expression).unwrap();
        assert_eq!(nested.len(), 1);
        assert_eq!(nested[0].name, None);
        let inner = tree.arguments(arguments[3].expression).unwrap();
        assert_eq!(
            tree.nodes[inner[0].name.unwrap().0 as usize]
                .text
                .as_deref(),
            Some("named")
        );
    });
}

#[test]
fn block_projection_preserves_statement_and_nested_block_kinds() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code { value := 1; if value { return value; } #run 2; }";
        let tree = first_capture_tree(UnitId(150), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code capture");
        tree.validate().unwrap();
        assert!(
            tree.nodes
                .iter()
                .any(|node| node.kind == CodeNodeKind::Declaration)
        );
        assert!(tree.nodes.iter().any(|node| node.kind == CodeNodeKind::If));
        assert!(
            tree.nodes
                .iter()
                .any(|node| node.kind == CodeNodeKind::Return)
        );
        assert!(
            tree.nodes
                .iter()
                .any(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Run))
        );
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " value := 1; if value { return value; } #run 2; "
        );
    });
}

#[test]
fn imperative_declarations_render_in_statement_order() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code { if true { inner := 2; } value := 1; }";
        let tree = first_capture_tree(UnitId(152), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid mixed block capture");
        tree.validate().unwrap();
        assert_eq!(
            tree.nodes[tree.root.0 as usize]
                .child_edges
                .iter()
                .map(|edge| edge.role)
                .collect::<Vec<_>>(),
            vec![
                CodeChildRole::BlockStatement(0),
                CodeChildRole::BlockStatement(1)
            ]
        );
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " if true { inner := 2; } value := 1; "
        );
    });
}

#[test]
fn nested_code_capture_projects_its_detached_body_once() {
    jai_base::run_on_compiler_stack(|| {
        let source =
            b"outer := #code { inner := #code { value := 3; return value; }; return #insert inner; };";
        let tree = first_capture_tree(UnitId(157), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid nested Code capture");
        tree.validate().unwrap();

        let code_directives = tree
            .nodes
            .iter()
            .filter(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Code))
            .collect::<Vec<_>>();
        let [directive] = code_directives.as_slice() else {
            panic!("nested Code directive was not projected exactly once");
        };
        let payload = tree
            .node(directive.id)
            .unwrap()
            .child(CodeChildRole::DirectiveExpression)
            .expect("nested capture body");
        assert_eq!(tree.nodes[payload.0 as usize].kind, CodeNodeKind::Block);
        assert_eq!(
            tree.nodes
                .iter()
                .filter(|node| node.kind == CodeNodeKind::Ident
                    && node.text.as_deref() == Some("value"))
                .count(),
            1,
            "the captured return resolves to one parser-owned identifier node: {:#?}",
            tree.nodes
                .iter()
                .map(|node| (&node.kind, &node.text, &node.child_edges))
                .collect::<Vec<_>>()
        );
    });
}

#[test]
fn nested_capture_is_issued_only_by_its_owning_payload() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"outer := #code { inner := #code { value := 3; return value; }; return #insert inner; };";
        let file = IrFile::parse(FileId(15), source.as_slice().into());
        let (id, _) = file.outline().declarations().next().unwrap();
        let declaration = file.lower_declaration(id).unwrap();
        // Unlike a token lookup, lowering issues only the accessible quote.
        // Its nested directive must not also be accessible through the outer arena.
        let outer = quote_payload(&declaration);
        let inner = quote_payload(&outer);
        assert_eq!(inner.text(inner.span()), b"{ value := 3; return value; }");
        assert_eq!(inner.source().as_ptr(), file.source().as_ptr());
        let tree = crate::fragment_tree(
            scope(UnitId(159), file.file()),
            &inner,
            CodeSyntaxContextId(0),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " value := 3; return value; "
        );
        assert!(
            tree.nodes
                .iter()
                .all(|node| tree.authored_occurrence(node.id).is_none())
        );
    });
}

#[test]
fn macro_type_expression_identifiers_retain_exact_parser_origins() {
    jai_base::run_on_compiler_stack(|| {
        for source in [
            b"emit :: ($N: s64) #expand { `generic :: (value: $T, data: [N] T, extra: T = cast(T) N) -> T { return extra; } }".as_slice(),
            b"emit :: ($N: s64) #expand { `generic :: (value: $T, extra: T = cast(T) N) -> T { data: *[N + 1] T; nested: struct { field: [N] T; }; return extra; } }".as_slice(),
        ] {
            let parsed = parsed_file(FileId(183), source);
            let tree = macro_tree(UnitId(183), &parsed, "emit", CodeSyntaxContextId(0));
            tree.validate().unwrap();
            let mut extent_and_default_references = 0;
            for node in tree.nodes.iter().filter(|node| node.kind == CodeNodeKind::Ident) {
                let origin = retained_node(&tree, node.id, &parsed);
                let V::Name { token, .. } = parsed.tree.node(origin) else {
                    panic!("expected a type or expression name: {node:?}");
                };
                assert_eq!(parsed.tokens.span(token), tree.source_location(node.id).unwrap().range);
                if parsed.tokens.identifier_text(source, token).as_deref() == Some("N") {
                    assert!(tree.expression_node_ids.contains(&node.id));
                    extent_and_default_references += 1;
                }
            }
            assert!(extent_and_default_references >= 2, "extent and default must both be projected");
        }
    });
}

fn retained_node(
    tree: &CodeTree,
    node: crate::CodeNodeId,
    parsed: &OwnedParsed,
) -> jai_parse::NodeId {
    let occurrence = tree.authored_occurrence(node).expect("authored occurrence");
    assert!(std::ptr::eq(occurrence.parsed(), parsed));
    let AuthoredSyntax::Node(id) = occurrence.syntax() else {
        panic!("expected syntax node, got {occurrence:?}")
    };
    id
}

#[test]
fn macro_loop_origins_distinguish_implicit_slots_and_explicit_names() {
    use CodeChildRole::{
        ForIndexDeclaration, ForIndexIdentifier, ForValueDeclaration, ForValueIdentifier,
    };
    let parsed = parsed_file(FileId(158), b"emit :: () #expand { for items { for it: items { for it, it_index: items { f(it, it_index); } } } }");
    let tree = macro_tree(UnitId(158), &parsed, "emit", CodeSyntaxContextId(0));
    let loops = tree
        .nodes
        .iter()
        .filter(|n| n.kind == CodeNodeKind::For)
        .collect::<Vec<_>>();
    assert_eq!(loops.len(), 3);
    for (count, node) in loops.iter().enumerate() {
        let owner = retained_node(&tree, node.id, &parsed);
        let V::ForLoop { parts } = parsed.tree.node(owner) else {
            panic!("expected a for loop")
        };
        let mut bindings = parsed.tree.list(parts.bindings);
        assert_eq!(bindings.len(), count);
        for (role, decl, slot) in [
            (
                ForValueIdentifier,
                ForValueDeclaration,
                MacroIteratorSlot::Value,
            ),
            (
                ForIndexIdentifier,
                ForIndexDeclaration,
                MacroIteratorSlot::Index,
            ),
        ] {
            let ident = node.child(role).unwrap();
            if let Some(binding) = bindings.next() {
                assert_eq!(retained_node(&tree, ident, &parsed), binding);
                assert_eq!(
                    retained_node(&tree, node.child(decl).unwrap(), &parsed),
                    binding
                );
            } else {
                assert!(node.child(decl).is_none());
                let origin = tree.authored_occurrence(ident).unwrap();
                assert!(std::ptr::eq(origin.parsed(), parsed.as_ref()));
                assert_eq!(origin.syntax(), AuthoredSyntax::ImplicitIterator {
                    owner,
                    slot
                });
            }
        }
    }
}

#[test]
fn macro_body_nested_code_reference_belongs_to_the_quoted_return() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"macro_proc :: () #expand { code := #code { local := 3; return local; }; return #insert code; }";
        let parsed = parsed_file(FileId(15), source);
        let tree = macro_tree(UnitId(158), &parsed, "macro_proc", CodeSyntaxContextId(0));
        tree.validate().unwrap();

        let locals = tree
            .nodes
            .iter()
            .filter(|node| {
                node.kind == CodeNodeKind::Ident && node.text.as_deref() == Some("local")
            })
            .collect::<Vec<_>>();
        let [local] = locals.as_slice() else {
            panic!("expected one captured Code reference to `local`: {locals:?}");
        };
        let quote = parsed
            .tree
            .nodes()
            .find_map(|(_, node)| match node {
                V::Directive { token, values } if parsed.tokens.kind(token) == K::DirCode => {
                    parsed.tree.list(values).next()
                },
                _ => None,
            })
            .unwrap();
        let V::Block { items } = parsed.tree.node(quote) else {
            panic!("quoted block")
        };
        let V::Control {
            keyword: K::Return,
            arguments,
            ..
        } = parsed
            .tree
            .node(parsed.tree.list(items).next_back().unwrap())
        else {
            panic!("quoted return")
        };
        let reference = retained_node(&tree, local.id, &parsed);
        assert!(matches!(parsed.tree.node(reference), V::Name { .. }));
        assert_eq!(parsed.tree.list(arguments).collect::<Vec<_>>(), [reference]);
    });
}

#[test]
fn macro_body_root_projects_runtime_and_directive_else_chains() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"macro_proc :: (input: s32) #expand {\n\
    if true { runtime_first := input; } else if false { runtime_second := input; } else { runtime_third := input; }\n\
    #if true { directive_first := input; } else #if false { directive_second := input; } else { directive_third := input; }\n\
}\n";
        let parsed = parsed_file(FileId(182), source);
        let tree = macro_tree(UnitId(182), &parsed, "macro_proc", CodeSyntaxContextId(8));
        tree.validate().unwrap();
        assert_conditional_chains(&tree, &parsed, ConditionalView::Macro, [2, 2]);
        let mut inputs = Vec::new();
        for node in tree.nodes.iter().filter(|node| {
            node.kind == CodeNodeKind::Ident && node.text.as_deref() == Some("input")
        }) {
            let reference = retained_node(&tree, node.id, &parsed);
            let V::Name { token, .. } = parsed.tree.node(reference) else {
                panic!("input name")
            };
            assert_eq!(
                parsed.tokens.span(token),
                tree.source_location(node.id).unwrap().range
            );
            assert_eq!(
                parsed.tokens.identifier_text(source, token).as_deref(),
                Some("input")
            );
            assert!(tree.expression_node_ids.contains(&node.id));
            inputs.push(reference);
        }
        assert_eq!(inputs.len(), 6, "all branch references retain origins");
        let body = retained_node(&tree, tree.root, &parsed);
        assert!(matches!(parsed.tree.node(body), V::Block { .. }));
        let mut body_range = parsed.tree.span(body);
        body_range.start += 1;
        body_range.end -= 1;
        let body_members = tree.nodes[tree.root.0 as usize]
            .child_edges
            .iter()
            .filter(|edge| matches!(edge.role, CodeChildRole::BlockStatement(_)))
            .map(|edge| tree.nodes[edge.node.0 as usize].kind.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            body_members,
            [CodeNodeKind::If, CodeNodeKind::If,],
            "runtime and static branches share the public Code_If shape"
        );
        let rendered = tree.render_node(tree.root).unwrap();
        assert_eq!(
            rendered.as_bytes(),
            &source[body_range.start as usize..body_range.end as usize],
            "macro root rendering retains both conditional branches"
        );

        let mut roundtrip = b"reparsed :: () #expand {\n".to_vec();
        roundtrip.extend_from_slice(rendered.as_bytes());
        roundtrip.extend_from_slice(b"\n}\n");
        let reparsed = parsed_file(FileId(183), &roundtrip);
        let reparsed_tree = macro_tree(UnitId(183), &reparsed, "reparsed", CodeSyntaxContextId(8));
        reparsed_tree.validate().unwrap();
        assert_conditional_chains(&reparsed_tree, &reparsed, ConditionalView::Macro, [2, 2]);
    });
}

#[test]
fn quoted_control_in_an_argument_replays_only_the_selected_statement() {
    for (statement, kind) in [
        ("if true 1; else 2;", CodeNodeKind::If),
        ("while true if self.position == { }", CodeNodeKind::While),
        ("for 0..2 { f(it); }", CodeNodeKind::For),
    ] {
        let source = format!("main :: () {{ inspect(#code {statement}); }} after :: 1;");
        let file = jai_ir::IrFile::parse(FileId(15), source.into_bytes().into());
        assert!(file.diagnostics().next().is_none());
        let mut declarations = file.outline().declarations();
        let (main, _) = declarations.next().unwrap();
        assert_eq!(
            declarations.count(),
            1,
            "the next declaration is not captured"
        );
        let body = file.lower_procedure_body(main).unwrap();
        assert!(body.replay_diagnostics().is_empty());
        let payload = quote_payload(&body);
        assert!(matches!(payload.root(), jai_ir::FragmentRoot::Statement(_)));
        assert_eq!(payload.text(payload.span()), statement.as_bytes());
        let tree = crate::fragment_tree(
            scope(UnitId(155), file.file()),
            &payload,
            CodeSyntaxContextId(4),
        )
        .unwrap()
        .unwrap();
        assert_eq!(tree.classification, CodeClassification::Statement);
        assert_eq!(tree.node(tree.root).unwrap().kind, kind);
        assert_eq!(tree.render_node(tree.root).unwrap(), statement);
    }
}

#[test]
fn ifx_switch_in_a_quoted_block_projects_as_a_statement() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code { ifx mode == { case .ON; return; } }";
        let tree = first_capture_tree(UnitId(155), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code capture");
        tree.validate().unwrap();
        let switch = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::If)
            .expect("statement selector");
        let crate::CodeNodeData::If { flags, .. } = switch.metadata else {
            panic!("switch metadata");
        };
        assert!(flags.contains(crate::CodeIfFlags::IS_SWITCH_STATEMENT));
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " ifx mode == { case .ON; return; } "
        );
    });
}

#[test]
fn single_control_statement_capture_uses_its_parser_owned_tree() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"switch_code := #code while true if self.position == { };";
        let tree = first_capture_tree(UnitId(155), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code capture");
        tree.validate().unwrap();

        let root = &tree.nodes[tree.root.0 as usize];
        assert_eq!(root.kind, CodeNodeKind::While);
        let loop_block = &tree.nodes[root.child(CodeChildRole::WhileBlock).unwrap().0 as usize];
        assert_eq!(loop_block.kind, CodeNodeKind::Block);
        assert!(
            loop_block
                .children_with(|role| matches!(role, CodeChildRole::BlockStatement(_)))
                .any(|child| tree.nodes[child.0 as usize].kind == CodeNodeKind::If),
            "the switch selector remains a nested Code_If"
        );
        assert_eq!(tree.classification, CodeClassification::Statement);
    });
}

#[test]
fn single_if_capture_projects_its_else_arm_on_the_code_if() {
    jai_base::run_on_compiler_stack(|| {
        let captures: &[(&[u8], CodeNodeKind)] = &[
            (b"#code if true return; else return;", CodeNodeKind::Return),
            (
                b"#code if true { return; } else { return; }",
                CodeNodeKind::Return,
            ),
            (
                b"#code if true return; else if false return; else return;",
                CodeNodeKind::If,
            ),
        ];
        for (index, (source, else_kind)) in captures.iter().enumerate() {
            let tree = first_capture_tree(
                UnitId(160 + index as u32),
                FileId(16),
                source,
                CodeSyntaxContextId(4),
            )
            .expect("valid #code control capture");
            tree.validate().unwrap_or_else(|error| {
                panic!(
                    "invalid CodeTree for '{}': {error:?}",
                    String::from_utf8_lossy(source)
                )
            });
            let root = &tree.nodes[tree.root.0 as usize];
            assert_eq!(
                root.kind,
                CodeNodeKind::If,
                "capture '{}'",
                String::from_utf8_lossy(source)
            );
            let else_branch = root
                .child(CodeChildRole::IfElseBlock)
                .unwrap_or_else(|| panic!("Code_If lacks its else role: {:?}", root.child_edges));
            let else_block = &tree.nodes[else_branch.0 as usize];
            assert_eq!(
                else_block.kind,
                CodeNodeKind::Block,
                "else role of {:?}",
                root.child_edges
            );
            assert!(
                else_block
                    .children_with(|role| matches!(role, CodeChildRole::BlockStatement(_)))
                    .any(|child| tree.nodes[child.0 as usize].kind == *else_kind),
                "else block lacks {else_kind:?}: {:?}",
                else_block.child_edges
            );
        }
    });
}

#[test]
fn code_capture_projects_runtime_and_directive_else_chains_with_exact_anchors() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () {\n\
    captured := #code {\n\
        if true { runtime_first := 1; } else if false { runtime_second := 2; } else { runtime_third := 3; }\n\
        #if true { directive_first := 4; } else #if false { directive_second := 5; } else { directive_third := 6; }\n\
    };\n\
}\n";
        let parsed = parsed_file(FileId(181), source);
        let file = IrFile::parse(parsed.file, parsed.source.clone());
        let (main, _) = file.outline().declarations().next().unwrap();
        let body = file.lower_procedure_body(main).unwrap();
        let payload = quote_payload(&body);
        let tree = crate::fragment_tree(
            scope(UnitId(181), parsed.file),
            &payload,
            CodeSyntaxContextId(7),
        )
        .unwrap()
        .unwrap();
        tree.validate().unwrap();
        assert_eq!(tree.source.as_ptr(), parsed.source.as_ptr());
        assert_conditional_chains(&tree, &parsed, ConditionalView::Capture, [2, 2]);
        let rendered = tree.render_node(tree.root).unwrap();
        for branch in [
            "runtime_first := 1;",
            "runtime_second := 2;",
            "runtime_third := 3;",
            "directive_first := 4;",
            "directive_second := 5;",
            "directive_third := 6;",
        ] {
            assert!(
                rendered.contains(branch),
                "captured rendering omitted `{branch}`: {rendered}"
            );
        }
    });
}

#[test]
fn directive_code_capture_lowers_a_payload_directive_without_a_wrapper() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code #location(generated_value);";
        let tree = first_capture_tree(UnitId(156), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code directive capture");
        tree.validate().unwrap();

        let root = &tree.nodes[tree.root.0 as usize];
        assert_eq!(
            root.kind,
            CodeNodeKind::Directive(jai_parse::DirectiveKind::Location)
        );
        let identifier = &tree.nodes[root
            .child(CodeChildRole::DirectiveExpression)
            .expect("location expression")
            .0 as usize];
        assert_eq!(identifier.kind, CodeNodeKind::Ident);
        assert_eq!(identifier.text.as_deref(), Some("generated_value"));
    });
}

#[test]
fn typed_aggregate_code_is_a_literal_with_type_instantiation_child() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code Foo.{42}";
        let tree = first_capture_tree(UnitId(151), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code aggregate capture");
        tree.validate().unwrap();
        assert_eq!(tree.nodes[tree.root.0 as usize].kind, CodeNodeKind::Literal);
        assert!(
            tree.nodes[tree.root.0 as usize]
                .child(CodeChildRole::StructLiteralTypeExpression)
                .is_some_and(
                    |child| tree.nodes[child.0 as usize].kind == CodeNodeKind::TypeInstantiation
                )
        );
    });
}

#[test]
fn contextual_aggregate_code_uses_parser_declaration_type_role() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code { value: Foo = .{ 1, 2 }; }";
        let tree = first_capture_tree(UnitId(154), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code block capture");
        tree.validate().unwrap();
        let literal = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some(".{ 1, 2 }"))
            .expect("contextual aggregate literal");
        let type_instantiation = literal
            .child(CodeChildRole::StructLiteralTypeExpression)
            .map(|child| &tree.nodes[child.0 as usize])
            .expect("contextual type-instantiation node");
        assert_eq!(type_instantiation.text.as_deref(), Some("Foo"));
        assert_eq!(type_instantiation.child_edges.len(), 1);
        let type_syntax_range = type_instantiation
            .semantic_type_syntax_range
            .expect("exact declared type syntax range");
        assert_eq!(
            &tree.source[type_syntax_range.start as usize..type_syntax_range.end as usize],
            b"Foo"
        );
        assert_ne!(
            type_instantiation.source.location().unwrap().range,
            type_syntax_range,
            "the schema range covers the literal; type anchors use the exact type syntax"
        );
    });
}

#[test]
fn declaration_code_payload_renders_its_source_item() {
    jai_base::run_on_compiler_stack(|| {
        for (source, expected) in [
            (b"#code a_constant :: 10;".as_slice(), " a_constant :: 10"),
            (b"#code value: s32 = 10;".as_slice(), " value: s32 = 10"),
            (
                b"#code Args :: struct { value: s32; }".as_slice(),
                " Args :: struct { value: s32; }",
            ),
        ] {
            let tree = first_capture_tree(UnitId(152), FileId(15), source, CodeSyntaxContextId(4))
                .expect("valid #code declaration capture");
            tree.validate().unwrap();
            assert_eq!(
                tree.nodes[tree.root.0 as usize].kind,
                CodeNodeKind::Declaration
            );
            assert_eq!(tree.render_node(tree.root).unwrap(), expected);
        }
    });
}

#[test]
fn captured_node_flags_follow_group_declaration_defer_and_spread_roles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code { a := (1 + 2); defer cleanup(); f(..xs); }";
        let tree = first_capture_tree(UnitId(154), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code block capture");
        let root = &tree.nodes[tree.root.0 as usize];
        assert_eq!(root.kind, CodeNodeKind::Block);
        assert_eq!(root.flags, CodeNodeFlags::default());

        let declaration = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::Declaration)
            .expect("captured declaration");
        assert!(
            declaration
                .flags
                .contains(CodeNodeFlags::ALLOWED_BY_CONTEXT)
        );
        let value = declaration
            .child(CodeChildRole::DeclarationExpression)
            .expect("declaration value");
        let value = &tree.nodes[value.0 as usize];
        assert_eq!(value.kind, CodeNodeKind::BinaryOperator);
        assert!(value.flags.contains(CodeNodeFlags::IS_PARENTHESIZED));

        let defer = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::Defer)
            .expect("deferred statement");
        assert!(defer.flags.contains(CodeNodeFlags::STATEMENT_IS_DEFERRED));
        let defer_body = defer
            .child(CodeChildRole::DeferBlock)
            .expect("deferred body");
        assert!(
            !tree.nodes[defer_body.0 as usize]
                .flags
                .contains(CodeNodeFlags::STATEMENT_IS_DEFERRED),
            "the defer flag is attached to its statement, not its children"
        );

        let spread = tree
            .nodes
            .iter()
            .find(|node| {
                node.operator_type
                    == Some(
                        jai_parse::compiler_operator_type_value(jai_parse::SyntaxOperator::Prefix(
                            jai_parse::operator_token(b"..").expect("spread operator token"),
                        ))
                        .expect("spread operator type"),
                    )
            })
            .expect("spread expression node");
        assert!(spread.flags.contains(CodeNodeFlags::EXPRESSION_IS_SPREAD));
        let spread_value = spread
            .child(CodeChildRole::UnarySubexpression)
            .expect("spread operand");
        assert!(
            !tree.nodes[spread_value.0 as usize]
                .flags
                .contains(CodeNodeFlags::EXPRESSION_IS_SPREAD),
            "the spread flag belongs to the parsed spread expression"
        );
    });
}

#[test]
fn source_views_and_procedure_headers_do_not_inherit_capture_declaration_flags() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"value := 1;\nwork :: (argument: s64) {}";
        let parsed = parsed_file(FileId(15), source);
        let source_tree = crate::project_source_code(UnitId(155), &parsed, b"/project/flags.jai")
            .unwrap()
            .expect("source CodeTree");
        let source_declarations = source_tree
            .nodes
            .iter()
            .filter(|node| node.kind == CodeNodeKind::Declaration)
            .collect::<Vec<_>>();
        assert!(!source_declarations.is_empty(), "source declarations exist");
        assert!(
            source_declarations
                .iter()
                .all(|node| { !node.flags.contains(CodeNodeFlags::ALLOWED_BY_CONTEXT) })
        );

        let file = IrFile::parse(parsed.file, parsed.source.clone());
        let (procedure, _) = file.outline().declarations().nth(1).unwrap();
        let header = crate::admitted_declaration_tree(
            scope(UnitId(155), parsed.file),
            parsed.source.clone().into(),
            &file,
            procedure,
            CodeSyntaxContextId(0),
            true,
        )
        .unwrap()
        .unwrap();
        let header_declarations = header
            .nodes
            .iter()
            .filter(|node| node.kind == CodeNodeKind::Declaration)
            .collect::<Vec<_>>();
        assert!(
            !header_declarations.is_empty(),
            "procedure parameters exist"
        );
        assert!(
            header_declarations
                .iter()
                .all(|node| { !node.flags.contains(CodeNodeFlags::ALLOWED_BY_CONTEXT) })
        );
    });
}

#[test]
fn named_aggregate_code_is_a_declaration_with_a_struct_type_instantiation() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code Args :: struct { value: s32; }";
        let mut tree = first_capture_tree(UnitId(153), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid #code aggregate declaration capture");
        tree.validate().unwrap();

        let declaration = &tree.nodes[tree.root.0 as usize];
        assert_eq!(declaration.kind, CodeNodeKind::Declaration);
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " Args :: struct { value: s32; }"
        );
        let type_inst = &tree.nodes[declaration
            .child(CodeChildRole::DeclarationType)
            .expect("declaration type")
            .0 as usize];
        assert_eq!(type_inst.kind, CodeNodeKind::TypeInstantiation);
        let structure = &tree.nodes[type_inst
            .child(CodeChildRole::TypeValuedExpression)
            .expect("type-valued expression")
            .0 as usize];
        assert_eq!(structure.kind, CodeNodeKind::Struct);
        assert_eq!(structure.text.as_deref(), Some("Args"));
        let structure_id = structure.id;
        tree.set_declaration_name(structure_id, "Renamed".into())
            .unwrap();
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " Renamed :: struct { value: s32; }"
        );
        tree.set_declaration_name(tree.root, "Final".into())
            .unwrap();
        assert_eq!(
            tree.nodes[structure_id.0 as usize].text.as_deref(),
            Some("Final")
        );
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            " Final :: struct { value: s32; }"
        );
    });
}

#[test]
fn captured_aggregate_name_edits_preserve_intervening_comments() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code Args :: /* retained */ struct { value: s32; }";
        let mut tree = first_capture_tree(UnitId(153), FileId(15), source, CodeSyntaxContextId(4))
            .expect("valid commented aggregate capture");
        tree.validate().unwrap();
        let declaration = tree.root;
        let type_node = tree.nodes[declaration.0 as usize]
            .child(CodeChildRole::DeclarationType)
            .expect("declaration type");
        let structure = tree.nodes[type_node.0 as usize]
            .child(CodeChildRole::TypeValuedExpression)
            .expect("struct type");
        assert_eq!(
            tree.render_node(declaration).unwrap(),
            " Args :: /* retained */ struct { value: s32; }"
        );
        tree.set_declaration_name(structure, "First".into())
            .unwrap();
        assert_eq!(
            tree.render_node(declaration).unwrap(),
            " First :: /* retained */ struct { value: s32; }"
        );
        tree.set_declaration_name(declaration, "Second".into())
            .unwrap();
        assert_eq!(
            tree.nodes[structure.0 as usize].text.as_deref(),
            Some("Second")
        );
        assert_eq!(
            tree.render_node(declaration).unwrap(),
            " Second :: /* retained */ struct { value: s32; }"
        );
    });
}

#[test]
fn captured_assignment_retains_operator_metadata() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code x = 7;";
        let tree = first_capture_tree(UnitId(181), FileId(18), source, CodeSyntaxContextId(0))
            .expect("valid #code assignment capture");
        tree.validate().unwrap();
        assert_eq!(
            tree.nodes[tree.root.0 as usize].operator_type,
            Some(u32::from(b'='))
        );
        assert_eq!(tree.render_node(tree.root).unwrap(), "x = 7");
    });
}

#[test]
fn a_typed_struct_literal_renders_as_written() {
    jai_base::run_on_compiler_stack(|| {
        for source in [&b"Vec.{5, 6}"[..], b"[2]int.{7, 8}"] {
            let tree = crate::test_fixtures::expression(UnitId(178), FileId(17), source);
            tree.validate().unwrap();
            let literal = &tree.nodes[tree.root.0 as usize];
            let type_node = literal
                .child(CodeChildRole::StructLiteralTypeExpression)
                .expect("written type role");
            assert_eq!(
                tree.nodes[type_node.0 as usize].kind,
                CodeNodeKind::TypeInstantiation
            );
            assert_eq!(
                tree.render_node(tree.root).unwrap().as_bytes(),
                source,
                "literal"
            );
            let written = std::str::from_utf8(source).unwrap().split(".{").next();
            assert_eq!(tree.render_node(type_node).ok().as_deref(), written);
        }
    });
}

#[test]
fn named_call_arguments_are_owned_by_their_argument_roles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"c := #code { helper :: (x: int) { g(a = 1, 2); } };";
        let tree = first_capture_tree(UnitId(179), FileId(17), source, CodeSyntaxContextId(0))
            .expect("valid #code block capture");
        tree.validate().unwrap();
        let call = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::ProcedureCall)
            .expect("call node");
        assert_eq!(call.kind, CodeNodeKind::ProcedureCall);
        let arguments = tree.arguments(call.id).unwrap();
        assert_eq!(arguments.len(), 2);
        assert_eq!(
            arguments[0]
                .name
                .map(|name| tree.nodes[name.0 as usize].text.clone()),
            Some(Some("a".into()))
        );
        assert_eq!(
            tree.nodes[arguments[0].expression.0 as usize]
                .text
                .as_deref(),
            Some("1")
        );
        assert_eq!(
            tree.nodes[arguments[1].expression.0 as usize]
                .text
                .as_deref(),
            Some("2")
        );
    });
}

#[test]
fn a_code_block_body_ends_at_its_own_brace_not_one_in_a_comment() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"c := #code { a(); // it's a } in a comment\n b(); };";
        let tree = first_capture_tree(UnitId(180), FileId(18), source, CodeSyntaxContextId(0))
            .expect("valid #code block capture");
        tree.validate().unwrap();
        let calls = tree
            .nodes
            .iter()
            .filter(|node| node.kind == CodeNodeKind::ProcedureCall)
            .filter_map(|node| node.text.as_deref())
            .collect::<Vec<_>>();
        assert_eq!(calls, ["a()", "b()"]);
    });
}

#[test]
fn code_capture_rejects_a_non_code_expression_identity() {
    let source = b"value := 1;";
    let file = IrFile::parse(FileId(18), source.as_slice().into());
    let (id, _) = file.outline().declarations().next().unwrap();
    let fragment = file.lower_declaration(id).unwrap();
    let mut expressions = fragment.expr_ids();
    let expression = expressions.next().unwrap();
    assert!(expressions.next().is_none());
    assert!(matches!(
        fragment.expr(expression),
        ExprView::Literal { .. }
    ));
    assert_eq!(fragment.text(fragment.expr_span(expression)), b"1");
}

#[test]
fn code_capture_reports_missing_payload() {
    let source = b"#code";
    let (fragment, diagnostics) = Fragment::parse_generated_expression(
        FileId(18),
        source.as_slice().into(),
        FragmentOrigin::Authored,
    );
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.message == "expected a quotation after `#code`")
    );
    let FragmentRoot::Expression(root) = fragment.root() else {
        panic!("#code expression recovery")
    };
    assert!(matches!(fragment.expr(root), ExprView::Invalid));
    assert_eq!(fragment.expr_span(root), TextRange::new(0, source.len()));
}

#[test]
fn empty_braced_code_capture_is_valid() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"#code {}";
        let tree = first_capture_tree(UnitId(184), FileId(18), source, CodeSyntaxContextId(0))
            .expect("empty braced #code capture");
        tree.validate().expect("valid empty block");
        assert_eq!(tree.classification, CodeClassification::Block);
        assert_eq!(tree.nodes[tree.root.0 as usize].kind, CodeNodeKind::Block);
        assert!(tree.nodes[tree.root.0 as usize].child_edges.is_empty());
        assert_eq!(tree.render_node(tree.root).unwrap(), "");
    });
}

#[test]
fn issued_declaration_replays_only_its_window_in_absolute_coordinates() {
    let mut source = b"donor :: () -> s32 { return 7; }\r\n".to_vec();
    source.extend(std::iter::repeat_n(b' ', 8192));
    let authored = b"donor :: () -> s32 #c_call { return 42; } @selected";
    let extent = TextRange::new(source.len(), source.len() + authored.len());
    source.extend_from_slice(authored);
    source.extend_from_slice(b"\r\nother :: 5;");
    let source: Arc<[u8]> = source.into();
    let backing: crate::CodeSourceText = Arc::clone(&source).into();
    let scope = ScopeRef {
        source: UnitId(2).into(),
        file: FileId(3),
        scope: 4,
    };
    let context = CodeSyntaxContextId(16);
    let note = TextRange::new(
        extent.end as usize - b"@selected".len(),
        extent.end as usize,
    );
    let file = IrFile::parse(scope.file, source.clone());
    let (selected, row) = file.outline().declarations().nth(1).unwrap();
    assert_eq!(row.span, extent);
    assert_eq!(row.notes(), &[note]);
    let header =
        crate::admitted_declaration_tree(scope, backing.clone(), &file, selected, context, true)
            .unwrap()
            .unwrap();
    let whole = crate::admitted_declaration_tree(scope, backing, &file, selected, context, false)
        .unwrap()
        .unwrap();
    for tree in [&header, &whole] {
        assert_eq!(tree.source.as_ptr(), source.as_ptr());
        assert_eq!(tree.node(tree.root).unwrap().text.as_deref(), Some("donor"));
        assert!(
            tree.nodes
                .iter()
                .all(|node| tree.authored_occurrence(node.id).is_none())
        );
        for node in &tree.nodes {
            let loc = node.source.location().unwrap();
            assert_eq!(loc.file, scope.file);
            assert!(loc.range.start >= extent.start && loc.range.end <= extent.end);
            assert_eq!(node.source.syntax_context(), Some(context));
        }
    }
    let annotation = header
        .node(header.root)
        .unwrap()
        .child(CodeChildRole::ProcedureHeaderNote(0))
        .unwrap();
    assert_eq!(header.source_location(annotation).unwrap().range, note);
    assert!(
        header
            .node(header.root)
            .unwrap()
            .child(CodeChildRole::ProcedureHeaderBody)
            .is_none()
    );
    let body = whole
        .node(whole.root)
        .unwrap()
        .child(CodeChildRole::ProcedureHeaderBody)
        .unwrap();
    let block = whole
        .node(body)
        .unwrap()
        .child(CodeChildRole::ProcedureBodyBlock)
        .unwrap();
    assert_eq!(whole.render_bytes(block).unwrap(), b"{ return 42; }");
}
