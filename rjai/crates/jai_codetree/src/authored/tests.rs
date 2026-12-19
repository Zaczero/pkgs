use std::sync::Arc;

use jai_base::{FileId, UnitId};

use super::*;
use crate::CodeNodeReference;

#[path = "alternatives.rs"]
mod alternatives;
mod expression;

#[test]
fn issued_flat_procedure_preserves_roles_locations_bytes_and_edits() {
    let source: Arc<[u8]> = [
        b"donor :: () -> s32 { return 7; }\r\n".as_slice(),
        &vec![b' '; 4096],
        b"donor :: () -> s32 #c_call { return cast(s32) \"\xff\"[0]; } @selected\r\n",
    ]
    .concat()
    .into();
    let scope = ScopeRef {
        source: UnitId(7).into(),
        file: FileId(9),
        scope: 11,
    };
    let context = CodeSyntaxContextId(16);
    let file = IrFile::parse(scope.file, Arc::clone(&source));
    assert!(file.diagnostics().next().is_none());
    let (selected, row) = file.outline().declarations().nth(1).unwrap();
    let backing: CodeSourceText = Arc::clone(&source).into();
    for header_only in [true, false] {
        let flat = admitted_declaration_tree(
            scope,
            backing.clone(),
            &file,
            selected,
            context,
            header_only,
        )
        .unwrap()
        .unwrap();
        assert_eq!(flat.source.as_ptr(), source.as_ptr());
        assert_eq!(flat.capture_scope, (!header_only).then_some(scope));
        assert_eq!(flat.classification, CodeClassification::Expression);
        assert_issued(&flat, scope, context);
        assert_eq!(flat.source_location(flat.root).unwrap().range, row.span);
        assert_eq!(
            flat.render_bytes(flat.root).unwrap(),
            &source[row.span.start as usize..row.span.end as usize]
        );
        let header = flat.node(flat.root).unwrap();
        assert_eq!(header.text.as_deref(), Some("donor"));
        assert_eq!(header.metadata, Data::ProcedureHeader {
            abi: vec![crate::CodeProcedureAbi::CCall],
            detached: None
        });
        assert_eq!(
            header.child(Role::ProcedureHeaderBody).is_none(),
            header_only
        );
        let note = header.child(Role::ProcedureHeaderNote(0)).unwrap();
        assert_eq!(flat.render_bytes(note).unwrap(), b"@selected");
        let result = header.child(Role::ProcedureReturn(0)).unwrap();
        assert_eq!(flat.render_bytes(result).unwrap(), b"s32 #c_call");
        if !header_only {
            let mut flat = flat;
            let body = flat
                .node(flat.root)
                .unwrap()
                .child(Role::ProcedureHeaderBody)
                .unwrap();
            let block = flat
                .node(body)
                .unwrap()
                .child(Role::ProcedureBodyBlock)
                .unwrap();
            let ret = flat
                .node(block)
                .unwrap()
                .child(Role::BlockStatement(0))
                .unwrap();
            let cast = flat
                .node(ret)
                .unwrap()
                .child(Role::ReturnArgumentExpression(0))
                .unwrap();
            let subscript = flat
                .node(cast)
                .unwrap()
                .child(Role::CastExpression)
                .unwrap();
            let index = flat
                .node(subscript)
                .unwrap()
                .child(Role::BinaryRight)
                .unwrap();
            assert!(flat.set_literal_s64(index, 1).unwrap());
            assert_eq!(
                flat.render_bytes(block).unwrap(),
                b"{ return cast(s32) \"\xff\"[1]; }"
            );
        }
    }
}

#[test]
fn admitted_header_omits_the_body_and_definition_requires_its_own_backing() {
    for expected_block in [
        "{ value := 5; return value; }",
        "{ value := fetch(); return value; }",
        "{ value := fetch(); value += 1; return value; }",
        "{ #assert(true); return 1; }",
        "{ push_context ctx { return 1; } }",
        "{ helper :: () { return; } return 1; }",
        "{ #run -> s32 { return 7; } return 1; }",
        "{ macro :: (x: Code) #expand { #insert x; } return 1; }",
        "{ alias :: (x: $T) -> T #modify gate(T) { return x; } return 1; }",
        "{ Lib :: #import \"Basic\"; return 1; }",
        "{ #import \"Basic\"; return 1; }",
        "{ #no_reset item := 7; }",
        "{ using,only(x) namespace; }",
        "{ using,except EXCLUDED namespace; }",
    ] {
        let source: Arc<[u8]> = format!("f :: () -> s32 {expected_block} @selected")
            .into_bytes()
            .into();
        let scope = ScopeRef {
            source: UnitId(1).into(),
            file: FileId(2),
            scope: 3,
        };
        let context = CodeSyntaxContextId(0);
        let file = IrFile::parse(scope.file, Arc::clone(&source));
        let (selected, _) = file.outline().declarations().next().unwrap();
        let backing: CodeSourceText = Arc::clone(&source).into();
        let header =
            admitted_declaration_tree(scope, backing.clone(), &file, selected, context, true)
                .unwrap()
                .unwrap();
        assert!(
            header
                .node(header.root)
                .unwrap()
                .child(Role::ProcedureHeaderBody)
                .is_none()
        );
        let procedure = admitted_declaration_tree(scope, backing, &file, selected, context, false)
            .unwrap()
            .unwrap();
        let body = procedure
            .node(procedure.root)
            .unwrap()
            .child(Role::ProcedureHeaderBody)
            .unwrap();
        let block = procedure
            .node(body)
            .unwrap()
            .child(Role::ProcedureBodyBlock)
            .unwrap();
        assert_eq!(
            procedure.render_bytes(block).unwrap(),
            expected_block.as_bytes()
        );
        let unrelated: CodeSourceText = source.as_ref().to_vec().into();
        assert!(
            admitted_declaration_tree(scope, unrelated, &file, selected, context, false)
                .unwrap()
                .is_none()
        );
    }
}

fn child(tree: &CodeTree, parent: CodeNodeId, role: Role) -> CodeNodeId {
    tree.node(parent).unwrap().child(role).unwrap()
}

// A projection owns its lexical locations and body links, even if the same
// bytes occur elsewhere in the source or the header was selected separately.
fn assert_origins(
    tree: &CodeTree,
    unit: impl Into<jai_base::SourceOwnerIdentity<UnitId>>,
    file: FileId,
    context: CodeSyntaxContextId,
) {
    let owner = unit.into();
    for node in &tree.nodes {
        let location = tree.source_location(node.id).unwrap();
        assert_eq!(location.owner, owner);
        assert_eq!(location.file, file);
        assert_eq!(node.source.syntax_context(), Some(context));
        let (holder, origin) = tree.lexical_origin(node.id).unwrap();
        assert!(std::ptr::eq(holder, tree));
        assert_eq!(origin, node.id);
        if let Some(body) = node.child(Role::ProcedureHeaderBody) {
            assert_eq!(tree.node(body).unwrap().metadata, Data::ProcedureBody {
                header: Some(CodeNodeReference::Local(node.id))
            });
        }
    }
}

fn assert_issued(tree: &CodeTree, scope: ScopeRef, context: CodeSyntaxContextId) {
    assert_origins(tree, scope.source, scope.file, context);
    // Parser-local IDs from a selected window are not full-file occurrences.
    assert!(
        tree.nodes
            .iter()
            .all(|node| tree.authored_occurrence(node.id).is_none())
    );
}

#[test]
fn macro_array_extent_keeps_the_expression_occurrence_not_the_element_type() {
    let source: Arc<[u8]> = b"emit :: () #expand { data: [T] T; }".as_slice().into();
    let parsed = Arc::new(jai_parse::parse_full_owned(FileId(93), source));
    let procedure = parsed
        .tree
        .nodes()
        .find_map(|(id, view)| matches!(view, V::Procedure { .. }).then_some(id))
        .unwrap();
    let tree = crate::project_macro_body(UnitId(93), &parsed, procedure, CodeSyntaxContextId(14))
        .unwrap()
        .unwrap();
    assert_origins(&tree, UnitId(93), FileId(93), CodeSyntaxContextId(14));
    let decl = tree
        .node(tree.root)
        .unwrap()
        .child(Role::BlockStatement(0))
        .unwrap();
    let ty = tree
        .node(decl)
        .unwrap()
        .child(Role::DeclarationType)
        .unwrap();
    let outer = tree.authored_occurrence(ty).unwrap();
    let V::ArrayType {
        extent: Some(expected_extent),
        element: Some(expected_type),
        ..
    } = outer.parsed().tree.node(match outer.syntax() {
        AuthoredSyntax::Node(id) => id,
        _ => panic!("expected a type node"),
    })
    else {
        panic!("array parser node")
    };
    let dimension = tree
        .node(ty)
        .unwrap()
        .child(Role::TypeArrayDimension)
        .unwrap();
    let element = tree
        .node(ty)
        .unwrap()
        .child(Role::TypeArrayElementType)
        .unwrap();
    let extent = tree.authored_occurrence(dimension).unwrap();
    let inner = tree.authored_occurrence(element).unwrap();
    assert_eq!(extent.syntax(), AuthoredSyntax::Node(expected_extent));
    assert_eq!(inner.syntax(), AuthoredSyntax::Node(expected_type));
    assert_ne!(
        extent, inner,
        "equal spelling must not merge distinct occurrences"
    );
    assert_eq!(tree.render_bytes(tree.root).unwrap(), b" data: [T] T; ");
    assert!(tree.expression_node_ids.contains(&dimension));
    assert!(!tree.expression_node_ids.contains(&element));
    assert_eq!(
        tree.node(element).unwrap().source.syntax_context(),
        Some(CodeSyntaxContextId(14))
    );
}

#[test]
fn full_file_projection_retains_one_parser_handle_per_shared_sidecar() {
    let source = (0..256)
        .map(|i| format!("item_{i} :: {i};\n"))
        .collect::<String>()
        .into_bytes();
    let parsed = Arc::new(jai_parse::parse_full_owned(FileId(93), source.into()));
    let tree = crate::project_source_code(UnitId(93), &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    let authored = tree
        .nodes
        .iter()
        .filter(|n| tree.authored_occurrence(n.id).is_some())
        .count();
    assert_eq!(authored, 512);
    let strong = Arc::strong_count(&parsed);
    eprintln!(
        "nodes={} authored_occurrences={authored} parser_strong_count={strong} CodeNode={} CodeSyntaxSource={} slot={}",
        tree.nodes.len(),
        size_of::<crate::CodeNode>(),
        size_of::<crate::CodeSyntaxSource>(),
        size_of::<Option<AuthoredSyntax>>()
    );
    assert_eq!(strong, 2);
    let twin = tree.clone();
    eprintln!(
        "after_graph_clone_parser_strong_count={}",
        Arc::strong_count(&parsed)
    );
    assert_eq!(Arc::strong_count(&parsed), 2);
    drop(tree);
    assert_eq!(Arc::strong_count(&parsed), 2);
    drop(twin);
    assert_eq!(Arc::strong_count(&parsed), 1);
}

#[test]
fn grafted_occurrence_follows_the_donor_even_with_identical_source() {
    let source: Arc<[u8]> = b"value: #type,distinct T;".as_slice().into();
    let parse = || Arc::new(jai_parse::parse_full_owned(FileId(93), Arc::clone(&source)));
    let recipient_parse = parse();
    let donor_parse = parse();
    let project = |parsed| {
        crate::project_source_code(UnitId(93), parsed, b"sample.jai")
            .unwrap()
            .unwrap()
    };
    let recipient = project(&recipient_parse);
    let donor = crate::CodeTreeStore::new()
        .publish(project(&donor_parse))
        .unwrap();
    let leaf = recipient
        .nodes
        .iter()
        .find(|node| node.kind == Kind::Ident)
        .unwrap()
        .id;
    let target = recipient.authored_occurrence(leaf).unwrap();
    assert_eq!(
        target.syntax(),
        donor.authored_occurrence(leaf).unwrap().syntax()
    );
    assert_ne!(target, donor.authored_occurrence(leaf).unwrap());
    let extracted = recipient.extract_subgraph(leaf).unwrap();
    assert_eq!(extracted.authored_occurrence(extracted.root), Some(target));
    let pinned = donor.extract_subgraph(leaf).unwrap();
    assert_eq!(
        pinned.authored_occurrence(pinned.root),
        donor.authored_occurrence(leaf)
    );
    let mut replacement = pinned.node(pinned.root).unwrap().clone();
    replacement.id = leaf;
    let grafted = recipient.replace_node(leaf, replacement).unwrap();
    assert_eq!(
        grafted.authored_occurrence(leaf),
        donor.authored_occurrence(leaf)
    );
    assert_eq!(grafted.render_bytes(grafted.root).unwrap(), source.as_ref());
}

#[test]
fn qualified_type_selector_keeps_its_token_instead_of_the_base_type_use() {
    for authored in [
        b"value: Namespace.Member;".as_slice(),
        b"value: Namespace.Inner.Member;",
    ] {
        let parsed = Arc::new(jai_parse::parse_full_owned(FileId(93), authored.into()));
        let mut tree = crate::project_source_code(UnitId(93), &parsed, b"sample.jai")
            .unwrap()
            .unwrap();
        assert_origins(&tree, UnitId(93), FileId(93), CodeSyntaxContextId(0));
        let decl = tree
            .node(tree.root)
            .unwrap()
            .child(Role::BlockMember(0))
            .unwrap();
        let ty = tree
            .node(decl)
            .unwrap()
            .child(Role::DeclarationType)
            .unwrap();
        let joint = tree
            .node(ty)
            .unwrap()
            .child(Role::TypeValuedExpression)
            .unwrap();
        let selector = tree.node(joint).unwrap().child(Role::BinaryRight).unwrap();
        let base = tree
            .nodes
            .iter()
            .find(|node| node.kind == Kind::Ident && node.text.as_deref() == Some("Namespace"))
            .unwrap()
            .id;
        let origin = tree.authored_occurrence(joint).unwrap();
        let AuthoredSyntax::Node(member) = origin.syntax() else {
            panic!("member expression node")
        };
        let V::Member { name, .. } = origin.parsed().tree.node(member) else {
            panic!("member parser node")
        };
        let expected = AuthoredSyntax::Selector(name);
        assert!(matches!(
            tree.authored_occurrence(base).unwrap().syntax(),
            AuthoredSyntax::Node(_)
        ));
        assert_eq!(
            tree.authored_occurrence(selector).unwrap().syntax(),
            expected
        );
        assert_eq!(
            tree.source_location(selector).unwrap().range,
            parsed.tokens.span(name)
        );
        assert_eq!(tree.render_bytes(tree.root).unwrap(), authored);
        assert!(tree.set_text(selector, Some("Other".into())).unwrap());
        assert_eq!(
            tree.authored_occurrence(selector).unwrap().syntax(),
            expected
        );
        let edited = tree.render_bytes(tree.root).unwrap();
        assert!(edited.ends_with(b".Other;"));
        assert!(parsed.source.ends_with(b".Member;"));
    }
}

#[test]
fn full_file_formals_keep_nested_default_occurrences() {
    let source = b"sample :: (items: ..int = .[7, 9], tail := 3, label: string = \"abc\") -> (result: int = 42) {}";
    let unit = UnitId(160);
    let file = FileId(15);
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.as_slice().into()));
    let mut tree = crate::project_source_code(unit, &parsed, b"sample.jai")
        .unwrap()
        .expect("full-file procedure defaults must use the flat projector");
    assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    let header = tree
        .node(tree.root)
        .unwrap()
        .child(Role::BlockMember(0))
        .unwrap();
    let outlined = IrFile::parse(file, Arc::clone(&parsed.source));
    let (definition, _) = outlined.outline().declarations().next().unwrap();
    let header_only = admitted_declaration_tree(
        ScopeRef {
            source: unit.into(),
            file,
            scope: 0,
        },
        parsed.source.clone().into(),
        &outlined,
        definition,
        CodeSyntaxContextId(0),
        true,
    )
    .unwrap()
    .expect("admitted formals");
    let signature = header_only.node(header_only.root).unwrap();
    assert_eq!(signature.procedure_argument_count, 3);
    assert!(signature.child(Role::ProcedureHeaderBody).is_none());
    assert_eq!(header_only.render_bytes(header_only.root).unwrap(), source);
    assert_eq!(tree.node(header).unwrap().procedure_argument_count, 3);
    for (role, default) in [
        (Role::ProcedureParameter(0), b".[7, 9]".as_slice()),
        (Role::ProcedureParameter(1), b"3"),
        (Role::ProcedureParameter(2), b"\"abc\""),
        (Role::ProcedureReturn(0), b"42"),
    ] {
        let formal = tree.node(header).unwrap().child(role).unwrap();
        let slot = signature.child(role).unwrap();
        let default_value = child(&header_only, slot, Role::DeclarationExpression);
        assert_eq!(header_only.render_bytes(default_value).unwrap(), default);
        assert_eq!(
            header_only.source_location(slot),
            tree.source_location(formal)
        );
        let origin = tree.authored_occurrence(formal).unwrap();
        let AuthoredSyntax::Node(binding) = origin.syntax() else {
            panic!("expected authored binder")
        };
        assert!(matches!(parsed.tree.node(binding), V::Name { .. }));
        let value = tree
            .node(formal)
            .unwrap()
            .child(Role::DeclarationExpression)
            .unwrap();
        assert_eq!(tree.render_bytes(value).unwrap(), default);
        if role == Role::ProcedureParameter(0) {
            let ty = tree
                .node(formal)
                .unwrap()
                .child(Role::DeclarationType)
                .unwrap();
            let expected_formal = parsed
                .tree
                .nodes()
                .find_map(|(_, item)| match item {
                    V::Declaration {
                        form: DeclForm::Parameter,
                        declaration,
                    } if parsed
                        .tree
                        .list(declaration.targets)
                        .any(|id| id == binding) =>
                    {
                        Some(declaration)
                    },
                    _ => None,
                })
                .unwrap();
            let V::Unary {
                op: K::DotDot,
                value: element,
            } = parsed.tree.node(expected_formal.ty.unwrap())
            else {
                panic!("variadic type")
            };
            assert_eq!(
                tree.authored_occurrence(ty).unwrap().syntax(),
                AuthoredSyntax::Node(element)
            );
            let AuthoredSyntax::Node(array) = tree.authored_occurrence(value).unwrap().syntax()
            else {
                panic!("array default")
            };
            assert_eq!(Some(array), parsed.tree.list(expected_formal.values).next());
            let V::Brace { values, .. } = parsed.tree.node(array) else {
                panic!("array literal")
            };
            for (index, id) in parsed.tree.list(values).enumerate() {
                let child = tree
                    .node(value)
                    .unwrap()
                    .child(Role::ArrayLiteralMember(index as u32))
                    .unwrap();
                assert_eq!(
                    tree.authored_occurrence(child).unwrap().syntax(),
                    AuthoredSyntax::Node(id)
                );
            }
            let first = tree
                .node(value)
                .unwrap()
                .child(Role::ArrayLiteralMember(0))
                .unwrap();
            tree.set_literal_s64(first, 17).unwrap();
            assert_eq!(tree.render_bytes(value).unwrap(), b".[17, 9]");
        }
    }
}

#[test]
fn grouped_full_file_formals_keep_distinct_binders_for_a_shared_type() {
    let source = b"sample :: (first, second: s32) -> s32 { return second; }";
    let file = FileId(15);
    let unit = UnitId(160);
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.as_slice().into()));
    let tree = crate::project_source_code(unit, &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    let header = tree
        .node(tree.root)
        .unwrap()
        .child(Role::BlockMember(0))
        .unwrap();
    let first = tree
        .node(header)
        .unwrap()
        .child(Role::ProcedureParameter(0))
        .unwrap();
    let second = tree
        .node(header)
        .unwrap()
        .child(Role::ProcedureParameter(1))
        .unwrap();
    assert_ne!(
        tree.authored_occurrence(first),
        tree.authored_occurrence(second)
    );
    let first_type = tree
        .node(first)
        .unwrap()
        .child(Role::DeclarationType)
        .unwrap();
    let second_type = tree
        .node(second)
        .unwrap()
        .child(Role::DeclarationType)
        .unwrap();
    assert_eq!(
        tree.authored_occurrence(first_type),
        tree.authored_occurrence(second_type)
    );
}

#[test]
fn full_file_control_and_dot_reference_their_actual_syntax() {
    // Include the protocol's transfer role-collision witness and a written loop target.
    let source = b"main :: () { continue; remove; value[0]; widget.selected; break outer; }";
    let unit = UnitId(97);
    let file = FileId(97);
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.as_slice().into()));
    let tree = crate::project_source_code(unit, &parsed, b"sample.jai")
        .unwrap()
        .expect("full-file control and expression roles");
    assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    let node = |kind| tree.nodes.iter().find(|node| node.kind == kind).unwrap();
    for (kind, control_type) in [(Kind::Break, 0), (Kind::Continue, 1), (Kind::Remove, 2)] {
        assert_eq!(node(kind).metadata, Data::LoopControl { control_type });
    }
    let jump = node(Kind::Continue);
    let origin = tree.authored_occurrence(jump.id).unwrap();
    let AuthoredSyntax::Node(id) = origin.syntax() else {
        panic!("expected a control statement")
    };
    assert!(matches!(parsed.tree.node(id), V::Control {
        keyword: K::Continue,
        ..
    }));
    let named_break = node(Kind::Break);
    let AuthoredSyntax::Node(break_id) = tree.authored_occurrence(named_break.id).unwrap().syntax()
    else {
        panic!("expected a break statement")
    };
    let V::Control { arguments, .. } = parsed.tree.node(break_id) else {
        panic!("expected a control statement")
    };
    let target = named_break.child(Role::LoopControlTarget).unwrap();
    assert_eq!(
        tree.authored_occurrence(target).unwrap().syntax(),
        AuthoredSyntax::Node(only(parsed.tree.list(arguments)).unwrap())
    );
    let dot = node(Kind::BinaryOperator);
    let AuthoredSyntax::Node(id) = tree.authored_occurrence(dot.id).unwrap().syntax() else {
        panic!("expected a member occurrence")
    };
    let V::Member {
        base: Some(base),
        name,
    } = parsed.tree.node(id)
    else {
        panic!("expected parsed member")
    };
    let left = dot.child(Role::BinaryLeft).unwrap();
    let right = dot.child(Role::BinaryRight).unwrap();
    assert!(
        tree.expression_node_ids
            .windows(3)
            .any(|ids| ids == [dot.id, left, right])
    );
    assert_eq!(
        tree.authored_occurrence(left).unwrap().syntax(),
        AuthoredSyntax::Node(base)
    );
    assert_eq!(
        tree.authored_occurrence(right).unwrap().syntax(),
        AuthoredSyntax::Selector(name)
    );
}

#[test]
fn admitted_quote_projects_control_arms_and_directive_boundaries() {
    let scope = ScopeRef {
        source: UnitId(77).into(),
        file: FileId(3),
        scope: 4,
    };
    let context = CodeSyntaxContextId(17);
    let source: Arc<[u8]> = b"// padding\nc :: #code { #scope_file; for outer: 0..2 { if true break outer; else continue outer; } #if true { item := table[0]; } else #if false { return; } #run 2; copy :: #code item; };".as_slice().into();
    let file = IrFile::parse(scope.file, source.clone());
    let (id, _) = file.outline().declarations().next().unwrap();
    let declaration = file.lower_declaration(id).unwrap();
    let syntax = declaration
        .expr_ids()
        .find_map(|id| match declaration.expr(id) {
            jai_ir::ExprView::Quoted { syntax } => Some(syntax),
            _ => None,
        })
        .unwrap();
    let fragment = declaration.lower_quote(syntax).unwrap();
    let tree = crate::fragment_tree(scope, &fragment, context)
        .unwrap()
        .unwrap();
    assert_issued(&tree, scope, context);
    assert_eq!(tree.classification, CodeClassification::Block);
    let range = fragment.span();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        &source[range.start as usize + 1..range.end as usize - 1]
    );
    let statement = |i| child(&tree, tree.root, Role::BlockStatement(i));
    assert_eq!(tree.render_bytes(statement(0)).unwrap(), b"#scope_file;");
    let body = child(&tree, statement(1), Role::ForBlock);
    let branch = child(&tree, body, Role::BlockStatement(0));
    for (role, kind) in [
        (Role::IfThenBlock, Kind::Break),
        (Role::IfElseBlock, Kind::Continue),
    ] {
        let arm = child(&tree, branch, role);
        let jump = child(&tree, arm, Role::BlockStatement(0));
        assert_eq!(tree.node(jump).unwrap().kind, kind);
        let target = child(&tree, jump, Role::LoopControlTarget);
        assert_eq!(tree.render_bytes(target).unwrap(), b"outer");
    }
    let alternative = child(&tree, statement(2), Role::IfElseBlock);
    let nested = child(&tree, alternative, Role::BlockStatement(0));
    for (branch, condition) in [(statement(2), "true"), (nested, "false")] {
        let branch = tree.node(branch).unwrap();
        assert_eq!(branch.metadata, Data::If {
            flags: crate::CodeIfFlags::IS_STATIC,
            static_flags: crate::CodeStaticIfFlags::empty()
        });
        assert_eq!(
            tree.render_node(branch.child(Role::IfCondition).unwrap())
                .unwrap(),
            condition
        );
    }
    assert_eq!(tree.render_bytes(statement(3)).unwrap(), b"#run 2;");
    let copy = child(&tree, tree.root, Role::BlockMember(0));
    let quote = child(&tree, copy, Role::DeclarationExpression);
    assert_eq!(
        tree.node(quote).unwrap().kind,
        Kind::Directive(jai_parse::DirectiveKind::Code)
    );
    assert_eq!(
        tree.render_bytes(child(&tree, quote, Role::DirectiveExpression))
            .unwrap(),
        b"item"
    );
}

#[test]
fn written_iterator_binders_keep_their_own_occurrences() {
    let source = b"sample :: () { for val, idx: items { if val break; else continue; } }";
    let (unit, file) = (UnitId(5050), FileId(5050));
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.as_slice().into()));
    let tree = crate::project_source_code(unit, &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    let loop_node = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::For)
        .unwrap();
    let AuthoredSyntax::Node(id) = tree.authored_occurrence(loop_node.id).unwrap().syntax() else {
        panic!("expected a loop occurrence")
    };
    let V::ForLoop { parts } = parsed.tree.node(id) else {
        panic!("expected a loop")
    };
    let mut bindings = parsed.tree.list(parts.bindings);
    for pair in [[Role::ForValueIdentifier, Role::ForValueDeclaration], [
        Role::ForIndexIdentifier,
        Role::ForIndexDeclaration,
    ]] {
        let binding = bindings.next().unwrap();
        for role in pair {
            let child = loop_node.child(role).unwrap();
            assert_eq!(
                tree.authored_occurrence(child).unwrap().syntax(),
                AuthoredSyntax::Node(binding)
            );
        }
    }
    assert!(bindings.next().is_none());
}

#[test]
fn full_file_nested_control_projects_authored_endpoints_and_not_implicit_binders() {
    let source = b"sample :: () { if true { while false { for 0..1 { value := it; } } } }";
    let (unit, file) = (UnitId(5049), FileId(5049));
    let parsed = Arc::new(jai_parse::parse_full_owned(file, source.as_slice().into()));
    let tree = crate::project_source_code(unit, &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    let slots = tree
        .expression_node_ids
        .iter()
        .map(|&id| {
            let range = tree.source_location(id).unwrap().range;
            (
                tree.node(id).unwrap().kind.clone(),
                &source[range.start as usize..range.end as usize],
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(slots, [
        (Kind::Ident, b"true".as_slice()),
        (Kind::Ident, b"false"),
        (Kind::For, b"for 0..1 { value := it; }"),
        (Kind::Literal, b"0"),
        (Kind::Literal, b"1"),
        (Kind::Ident, b"it"),
    ]);
    let loop_node = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::For)
        .unwrap();
    let AuthoredSyntax::Node(id) = tree.authored_occurrence(loop_node.id).unwrap().syntax() else {
        panic!("expected a loop occurrence")
    };
    let V::ForLoop { parts } = parsed.tree.node(id) else {
        panic!("expected a flat for node")
    };
    let V::Binary {
        op: K::DotDot,
        left,
        right,
    } = parsed.tree.node(parts.iteration)
    else {
        panic!("expected flat range endpoints")
    };
    for (role, syntax) in [
        (Role::ForIterationLeft, left),
        (Role::ForIterationRight, right),
    ] {
        let node = loop_node.child(role).unwrap();
        assert_eq!(
            tree.authored_occurrence(node).unwrap().syntax(),
            AuthoredSyntax::Node(syntax)
        );
    }
    for (identifier, declaration, name) in [
        (Role::ForValueIdentifier, Role::ForValueDeclaration, "it"),
        (
            Role::ForIndexIdentifier,
            Role::ForIndexDeclaration,
            "it_index",
        ),
    ] {
        assert!(loop_node.child(declaration).is_none());
        let ident = loop_node.child(identifier).unwrap();
        assert_eq!(tree.node(ident).unwrap().text.as_deref(), Some(name));
        assert!(tree.authored_occurrence(ident).is_none());
    }
    let local_use = tree
        .nodes
        .iter()
        .find(|node| {
            node.text.as_deref() == Some("it")
                && Some(node.id) != loop_node.child(Role::ForValueIdentifier)
        })
        .unwrap();
    assert!(
        matches!(tree.authored_occurrence(local_use.id).unwrap().syntax(), AuthoredSyntax::Node(id)
        if matches!(parsed.tree.node(id), V::Name { .. }))
    );
}

#[test]
fn issued_aggregate_and_binding_roles_keep_the_selected_extent() {
    let source: Arc<[u8]> = br#"// Offset the selected declarations.
Aligned :: struct { a: int #align 8; b: *u8 #align 4; }
Static :: struct { #if OS == .LINUX { A :: *void; } else { A :: u32; } }
Readable :: interface { value: s32; }
Fruit :: struct { number: s32; } @fruit_struct
Vector :: struct { x: s32; y: s32 = 9; }
Packet :: union { bits: u64; address: *u8; }
Mode :: enum u8 { ZERO; EXPLICIT :: 4; }
Flags :: enum_flags u32 { FIRST :: 1; SECOND :: 2; }
value: s32 = 3; @fruit_global
Style :: struct { state_flags: enum_flags u32 { INSIDE :: 1; }; next: int; }
Envelope :: struct { ptr: *struct { a: int; }; child: union { x: int; }; }
Derived :: struct { using #as base: Base; kind = .DERIVED; }
Outer :: struct { inner: struct { #as using allocator: Allocator; allocator.proc = allocate; } }
Foo :: struct { A :: struct { x: int; }; B :: 3; }
probe :: (pointer: *struct { item: s32; }, values: [2]union { low: s32; high: s32; }) -> enum_flags u32 { READY :: 1; } { }
Box :: struct (T: Type, n: s32 = 3) { value: T; }
count: s32 = 42;
limit :: 17;
"#
    .as_slice()
    .into();
    let scope = ScopeRef {
        source: UnitId(91).into(),
        file: FileId(92),
        scope: 4,
    };
    let context = CodeSyntaxContextId(11);
    let file = IrFile::parse(scope.file, Arc::clone(&source));
    let backing: CodeSourceText = Arc::clone(&source).into();
    let parsed = Arc::new(jai_parse::parse_full_owned(scope.file, source.clone()));
    let mut full = crate::project_source_code(scope.source, &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    assert_eq!(full.render_bytes(full.root).unwrap(), source.as_ref());
    assert_origins(&full, UnitId(91), scope.file, CodeSyntaxContextId(0));
    assert_eq!(file.outline().declarations().count(), 18);
    for (index, (selected, row)) in file.outline().declarations().enumerate() {
        let projected =
            admitted_declaration_tree(scope, backing.clone(), &file, selected, context, false)
                .unwrap()
                .unwrap();
        assert_eq!(projected.source.as_ptr(), source.as_ptr());
        assert_eq!(projected.capture_scope, Some(scope));
        assert_issued(&projected, scope, context);
        let member = child(&full, full.root, Role::BlockMember(index as u32));
        let expected = &source[row.span.start as usize..row.span.end as usize];
        let name = std::str::from_utf8(expected)
            .unwrap()
            .split([' ', ':'])
            .next()
            .unwrap();
        let (kind, role) = match name {
            "Mode" | "Flags" => (Kind::Enum, Role::EnumMemberBlock),
            "probe" => (Kind::ProcedureHeader, Role::ProcedureHeaderBody),
            "value" | "count" | "limit" => (Kind::Declaration, Role::DeclarationExpression),
            _ => (Kind::Struct, Role::StructDeclarationBlock),
        };
        let class = if kind == Kind::Declaration {
            CodeClassification::Declaration
        } else {
            CodeClassification::Expression
        };
        assert_eq!(projected.classification, class);
        for (tree, root) in [(&full, member), (&projected, projected.root)] {
            let node = tree.node(root).unwrap();
            assert_eq!(node.kind, kind, "{name}");
            assert_eq!(
                node.text.as_deref(),
                (kind != Kind::Declaration).then_some(name)
            );
            assert!(node.child(role).is_some(), "{name} missing {role:?}");
            assert_eq!(tree.source_location(root).unwrap().range, row.span);
            assert_eq!(tree.render_bytes(root).unwrap(), expected);
        }
    }
    let style = full
        .nodes
        .iter()
        .find(|node| node.text.as_deref() == Some("Style"))
        .unwrap()
        .id;
    let target = [
        Role::StructDeclarationBlock,
        Role::BlockMember(0),
        Role::DeclarationType,
        Role::TypeValuedExpression,
        Role::EnumMemberBlock,
        Role::BlockMember(0),
        Role::DeclarationExpression,
    ]
    .into_iter()
    .fold(style, |parent, role| {
        full.node(parent).unwrap().child(role).unwrap()
    });
    assert!(full.set_literal_s64(target, 5).unwrap());
    assert_eq!(
        full.render_bytes(style).unwrap(),
        b"Style :: struct { state_flags: enum_flags u32 { INSIDE :: 5; }; next: int; }"
    );
}

#[test]
fn issued_inline_restrictions_keep_editable_type_operands() {
    let input = "write :: (f: () #c_call, x: $T/.[int, Tag], y: $U / Type.[[]u8, *Tag, M.Item], z: $V/Allowed) { return; }";
    let source: Arc<[u8]> = input.as_bytes().into();
    let scope = ScopeRef {
        source: UnitId(1).into(),
        file: FileId(2),
        scope: 3,
    };
    let file = IrFile::parse(scope.file, Arc::clone(&source));
    assert!(file.diagnostics().next().is_none());
    let (selected, _) = file.outline().declarations().next().unwrap();
    let context = CodeSyntaxContextId(0);
    for header_only in [true, false] {
        let mut tree = admitted_declaration_tree(
            scope,
            source.clone().into(),
            &file,
            selected,
            context,
            header_only,
        )
        .unwrap()
        .unwrap();
        assert_issued(&tree, scope, context);
        assert_eq!(tree.render_bytes(tree.root).unwrap(), input.as_bytes());
        assert!(tree.expression_node_ids.is_empty());
        assert_eq!(
            tree.node(tree.root)
                .unwrap()
                .child(Role::ProcedureHeaderBody)
                .is_none(),
            header_only
        );
        let [simple, constructed, named] = [1, 2, 3].map(|i| {
            let formal = child(&tree, tree.root, Role::ProcedureParameter(i));
            let binder = child(&tree, formal, Role::DeclarationType);
            child(&tree, binder, Role::TypeConstraint)
        });
        assert_eq!(tree.node(named).unwrap().kind, Kind::Ident);
        let [simple, constructed] = [simple, constructed].map(|set| {
            assert_eq!(tree.node(set).unwrap().kind, Kind::TypeInstantiation);
            let list = child(&tree, set, Role::TypeValuedExpression);
            assert_eq!(
                tree.node(list).unwrap().literal,
                Some(crate::CodeLiteralValue::ArrayLiteral)
            );
            list
        });
        assert!(
            tree.node(simple)
                .unwrap()
                .child(Role::ArrayLiteralElementType)
                .is_none()
        );
        let element = child(&tree, constructed, Role::ArrayLiteralElementType);
        assert_eq!(tree.render_bytes(element).unwrap(), b"Type");
        assert_eq!(tree.node(element).unwrap().kind, Kind::TypeInstantiation);
        let element_name = child(&tree, element, Role::TypeValuedExpression);
        tree.set_identifier_name(element_name, "Alias".into())
            .unwrap();
        let tag = child(&tree, simple, Role::ArrayLiteralMember(1));
        let slice = child(&tree, constructed, Role::ArrayLiteralMember(0));
        let byte = child(&tree, slice, Role::TypeArrayElementType);
        let pointer = child(&tree, constructed, Role::ArrayLiteralMember(1));
        let pointee = child(&tree, pointer, Role::TypePointerTo);
        assert_ne!(tag, pointee);
        tree.set_identifier_name(tag, "Code".into()).unwrap();
        tree.set_identifier_name(byte, "u16".into()).unwrap();
        assert_eq!(
            tree.render_bytes(tree.root).unwrap(),
            input
                .replace("Type.[", "Alias.[")
                .replace("int, Tag", "int, Code")
                .replace("[]u8", "[]u16")
                .as_bytes()
        );
    }
}

#[test]
fn issued_signatures_preserve_abi_and_keep_export_prefixes_outside_the_header() {
    for input in [
        "external :: (value: s64) -> s64;",
        "external :: (value: s64) -> (int, int) #c_call #foreign lib;",
        "external :: (value: s64) -> int #c_call #foreign lib \"symbol\";",
        "external :: (value: s64) -> int #must #expand { return value; }",
        "macro :: (x: Code) #expand { #insert x; }",
        "#program_export \"main\" main :: () -> s32 #c_call { return 7; } @selected",
        "callback: (left, right: s32) -> (sum: s32, flag: bool) #no_context;",
        "callback: (value: s32) -> (result: s32);",
    ] {
        let source: Arc<[u8]> = input.as_bytes().into();
        let scope = ScopeRef {
            source: UnitId(91).into(),
            file: FileId(92),
            scope: 4,
        };
        let context = CodeSyntaxContextId(11);
        let file = IrFile::parse(scope.file, Arc::clone(&source));
        let (selected, row) = file.outline().declarations().next().unwrap();
        let backing: CodeSourceText = Arc::clone(&source).into();
        for header in [true, false] {
            if header && row.kind != jai_ir::DeclKind::Proc {
                continue;
            }
            let flat =
                admitted_declaration_tree(scope, backing.clone(), &file, selected, context, header)
                    .unwrap()
                    .unwrap();
            assert_issued(&flat, scope, context);
            assert_eq!(flat.capture_scope, (!header).then_some(scope));
            let written = input
                .strip_prefix("#program_export \"main\" ")
                .unwrap_or(input);
            let range = flat.source_location(flat.root).unwrap().range;
            assert_eq!(&input[range.start as usize..range.end as usize], written);
            // A grouped procedure type renders each formal independently,
            // but both declarations share the one written type node.
            let grouped = written.starts_with("callback: (left,");
            let expected = if grouped {
                "callback: (left: s32, right: s32) -> (sum: s32, flag: bool) #no_context;"
            } else {
                written
            };
            assert_eq!(
                flat.render_bytes(flat.root).unwrap(),
                expected.as_bytes(),
                "{input} header {header}"
            );
            let signature = if input.starts_with("callback:") {
                assert_eq!(flat.classification, CodeClassification::Declaration);
                let ty = child(&flat, flat.root, Role::DeclarationType);
                child(&flat, ty, Role::TypeValuedExpression)
            } else {
                assert_eq!(flat.classification, CodeClassification::Expression);
                flat.root
            };
            let signature = flat.node(signature).unwrap();
            assert_eq!(signature.kind, Kind::ProcedureHeader);
            if grouped {
                let [left, right] =
                    [0, 1].map(|i| signature.child(Role::ProcedureParameter(i)).unwrap());
                assert_ne!(left, right);
                assert_eq!(
                    child(&flat, left, Role::DeclarationType),
                    child(&flat, right, Role::DeclarationType)
                );
            }
            let abi = if input.contains("#c_call") {
                vec![crate::CodeProcedureAbi::CCall]
            } else if input.contains("#no_context") {
                vec![crate::CodeProcedureAbi::NoContext]
            } else {
                vec![]
            };
            assert_eq!(signature.metadata, Data::ProcedureHeader {
                abi,
                detached: None
            });
            assert_eq!(
                signature.child(Role::ProcedureHeaderBody).is_some(),
                !header && input.contains('{')
            );
            assert_eq!(
                signature.child(Role::ProcedureReturn(0)).is_some(),
                input.contains("->")
            );
            assert_eq!(
                signature.child(Role::ProcedureHeaderNote(0)).is_some(),
                input.contains("@selected")
            );
        }
    }
}

#[test]
fn admitted_compound_properties_share_their_written_targets() {
    for input in [
        "first, second := 11, 13;",
        "first, second: s32 = 11, 13;",
        "first, second: s32, float = 11, 1.5;",
        "first: s32, second: float = 11, 1.5;",
        "first:, record.value = 11, 13;",
        "first, second :: 4, 5;",
        "first, second: int;",
        "first, /*keep*/ second: s32 = 11, 13; @pair",
        "first, second: s32 : 11, 13;",
    ] {
        let source: Arc<[u8]> = input.as_bytes().into();
        let (unit, file) = (UnitId(91), FileId(92));
        let parsed = Arc::new(jai_parse::parse_full_owned(file, source.clone()));
        assert!(parsed.tree.diagnostics().is_empty());
        let mut tree = crate::project_source_code(unit, &parsed, b"sample.jai")
            .unwrap()
            .expect(input);
        assert_origins(&tree, unit, file, CodeSyntaxContextId(0));
        assert_eq!(tree.render_bytes(tree.root).unwrap(), input.as_bytes());
        let compound = tree
            .node(tree.root)
            .unwrap()
            .child(Role::BlockMember(0))
            .unwrap();
        let node = tree.node(compound).unwrap();
        let properties = node.child(Role::CompoundProperties).unwrap();
        assert!(tree.authored_occurrence(properties).is_none());
        let list = node.child(Role::CompoundAssignment).unwrap();
        let targets = &tree.node(list).unwrap().child_edges;
        assert_eq!(targets.len(), 2);
        let first = tree.authored_occurrence(targets[0].node).unwrap();
        let second = tree.authored_occurrence(targets[1].node).unwrap();
        assert_ne!(first, second);
        let AuthoredSyntax::Node(group) = tree.authored_occurrence(compound).unwrap().syntax()
        else {
            panic!("expected a declaration group")
        };
        let V::Declaration { declaration, .. } = parsed.tree.node(group) else {
            panic!("expected a declaration group")
        };
        for (target, edge) in parsed.tree.list(declaration.targets).zip(targets) {
            let place = match parsed.tree.node(target) {
                V::Target { place, ty, .. } => {
                    if let Some(ty) = ty {
                        let annotation = tree
                            .node(edge.node)
                            .unwrap()
                            .child(Role::DeclarationType)
                            .unwrap();
                        assert_eq!(
                            tree.authored_occurrence(annotation).unwrap().syntax(),
                            AuthoredSyntax::Node(ty)
                        );
                        assert_eq!(
                            tree.source_location(edge.node).unwrap().range,
                            parsed.tree.span(target)
                        );
                    }
                    place
                },
                _ => target,
            };
            assert_eq!(
                tree.authored_occurrence(edge.node).unwrap().syntax(),
                AuthoredSyntax::Node(place)
            );
        }
        if input == "first: s32, second: float = 11, 1.5;" {
            let annotation = tree
                .node(targets[1].node)
                .unwrap()
                .child(Role::DeclarationType)
                .unwrap();
            let name = tree
                .node(annotation)
                .unwrap()
                .child(Role::TypeValuedExpression)
                .unwrap();
            assert!(tree.set_identifier_name(name, "float64".into()).unwrap());
            assert_eq!(
                tree.render_bytes(tree.root).unwrap(),
                b"first: s32, second: float64 = 11, 1.5;"
            );
        }
        if input.contains("/*keep*/") {
            let second_value = tree
                .node(properties)
                .unwrap()
                .child(Role::DeclarationValue(0))
                .unwrap();
            assert!(tree.set_literal_s64(second_value, 23).unwrap());
            assert_eq!(
                tree.render_bytes(tree.root).unwrap(),
                b"first, /*keep*/ second: s32 = 11, 23; @pair"
            );
        }
        let input_file = IrFile::parse(file, source.clone());
        let scope = ScopeRef {
            source: unit.into(),
            file,
            scope: 4,
        };
        let mut count = 0;
        for (selected, _) in input_file.outline().declarations() {
            let issued = admitted_declaration_tree(
                scope,
                source.clone().into(),
                &input_file,
                selected,
                CodeSyntaxContextId(0),
                false,
            )
            .unwrap()
            .unwrap();
            assert_eq!(issued.classification, CodeClassification::Declaration);
            assert_issued(&issued, scope, CodeSyntaxContextId(0));
            assert_eq!(issued.render_bytes(issued.root).unwrap(), input.as_bytes());
            let list = child(&issued, issued.root, Role::CompoundAssignment);
            let places = &issued.node(list).unwrap().child_edges;
            assert_eq!(places.len(), 2);
            for (index, place) in places.iter().enumerate() {
                assert_eq!(place.role, Role::AggregateElement(index as u32));
                let modifier = if index == 1 && input.contains("record.value") {
                    crate::CodeArgumentModifier::Assign
                } else {
                    crate::CodeArgumentModifier::Declare
                };
                assert_eq!(place.modifier, modifier, "{input}");
            }
            let properties = child(&issued, issued.root, Role::CompoundProperties);
            let values = issued.node(properties).unwrap();
            assert_eq!(
                values.child(Role::DeclarationExpression).is_some(),
                input.contains('=') || input.contains("::") || input.contains(" : ")
            );
            assert_eq!(
                values.child(Role::DeclarationValue(0)).is_some(),
                values.child(Role::DeclarationExpression).is_some()
            );
            count += 1;
        }
        assert!(count > 0, "{input}");
    }
}

#[test]
fn interleaved_target_syntax_uses_only_the_demanded_body() {
    let source: Arc<[u8]> = b"// prefix
f :: () { first: s32, second: float = 11, 1.5; }"
        .as_slice()
        .into();
    let scope = ScopeRef {
        source: UnitId(91).into(),
        file: FileId(92),
        scope: 4,
    };
    let file = IrFile::parse(scope.file, source.clone());
    let (selected, row) = file.outline().declarations().next().unwrap();
    let backing: CodeSourceText = source.clone().into();
    let context = CodeSyntaxContextId(0);
    let tree = admitted_declaration_tree(scope, backing, &file, selected, context, false)
        .unwrap()
        .unwrap();
    assert_issued(&tree, scope, context);
    let compound = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::CompoundDeclaration)
        .unwrap();
    let list = tree
        .node(compound.child(Role::CompoundAssignment).unwrap())
        .unwrap();
    assert_eq!(list.child_edges.len(), 2);
    for child in &list.child_edges {
        assert!(
            tree.node(child.node)
                .unwrap()
                .child(Role::DeclarationType)
                .is_some()
        );
    }
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        &source[row.span.start as usize..row.span.end as usize]
    );
}

#[test]
fn full_file_cases_keep_the_marker_occurrence_not_an_invented_body_owner() {
    let source = b"sample :: () { if x == { case 1; return 2; case; return 3; } }";
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(3),
        source.as_slice().into(),
    ));
    let tree = project_source_code(UnitId(5), &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    let branch = tree
        .nodes
        .iter()
        .find(|node| node.kind == Kind::Case)
        .unwrap();
    let occurrence = tree.authored_occurrence(branch.id).unwrap();
    assert!(std::ptr::eq(occurrence.parsed(), parsed.as_ref()));
    let AuthoredSyntax::Node(marker) = occurrence.syntax() else {
        panic!("expected a marker")
    };
    let range = parsed.tree.span(marker);
    assert_eq!(
        &source[range.start as usize..range.end as usize],
        b"case 1;"
    );
    assert_eq!(tree.render_bytes(branch.id).unwrap(), b"case 1; return 2; ");
    let body = branch.child(Role::CaseThenBlock).unwrap();
    assert!(tree.authored_occurrence(body).is_none());
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
}

#[test]
fn selected_signature_owns_the_predicate_but_not_the_runtime_body() {
    let source: Arc<[u8]> =
        b"// padding\nf :: (x: $T) -> T #modify { return x != 7; } { return x; } @selected"
            .as_slice()
            .into();
    let scope = ScopeRef {
        source: UnitId(1).into(),
        file: FileId(3),
        scope: 4,
    };
    let file = IrFile::parse(scope.file, source.clone());
    let (selected, _) = file.outline().declarations().next().unwrap();
    let context = CodeSyntaxContextId(17);
    let parsed = Arc::new(jai_parse::parse_full_owned(scope.file, source.clone()));
    let full = project_source_code(scope.source, &parsed, b"sample.jai")
        .unwrap()
        .unwrap();
    let header = full
        .node(full.root)
        .unwrap()
        .child(Role::BlockMember(0))
        .unwrap();
    let modifier = full
        .node(header)
        .unwrap()
        .child(Role::ProcedureHeaderModifyDirective(0))
        .unwrap();
    let predicate = full.authored_occurrence(modifier).unwrap();
    let AuthoredSyntax::Node(node) = predicate.syntax() else {
        panic!("expected a directive node")
    };
    assert!(
        matches!(parsed.tree.node(node), V::Directive { token, .. } if parsed.tokens.kind(token) == K::DirModify)
    );
    for header_only in [true, false] {
        let tree = admitted_declaration_tree(
            scope,
            source.clone().into(),
            &file,
            selected,
            context,
            header_only,
        )
        .unwrap()
        .unwrap();
        assert_eq!(tree.capture_scope, (!header_only).then_some(scope));
        let root = tree.node(tree.root).unwrap();
        assert_eq!(root.child(Role::ProcedureHeaderBody).is_none(), header_only);
        let modifier = root.child(Role::ProcedureHeaderModifyDirective(0)).unwrap();
        assert_eq!(
            tree.render_bytes(modifier).unwrap(),
            b"#modify { return x != 7; }"
        );
        assert!(tree.authored_occurrence(modifier).is_none());
        assert_eq!(
            tree.render_bytes(tree.root).unwrap(),
            full.render_bytes(header).unwrap()
        );
    }
}

#[test]
fn full_file_preserves_prefix_occurrences_and_procedure_extents() {
    let source = br#"#runtime_support first :: () {} #no_context second :: () {} #program_export "other" third :: () {}"#;
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(93),
        source.as_slice().into(),
    ));
    let mut tree = crate::project_source_code(UnitId(93), &parsed, b"source.jai")
        .unwrap()
        .unwrap();
    assert_origins(&tree, UnitId(93), FileId(93), CodeSyntaxContextId(0));
    for (i, name) in ["first", "second", "third"].into_iter().enumerate() {
        let header = child(&tree, tree.root, Role::BlockMember(i as u32));
        assert_eq!(
            tree.render_node(header).unwrap(),
            format!("{name} :: () {{}}")
        );
    }
    let prefix = tree
        .node(tree.root)
        .unwrap()
        .child(Role::BlockStatement(1))
        .unwrap();
    let header = tree
        .node(tree.root)
        .unwrap()
        .child(Role::BlockMember(1))
        .unwrap();
    let AuthoredSyntax::Node(id) = tree.authored_occurrence(prefix).unwrap().syntax() else {
        panic!("expected a directive")
    };
    assert!(matches!(parsed.tree.node(id), V::Directive { .. }));
    tree.set_declaration_name(header, "renamed".into()).unwrap();
    let expected = br#"#runtime_support first :: () {} #no_context renamed :: () {} #program_export "other" third :: () {}"#;
    assert_eq!(tree.render_bytes(tree.root).unwrap(), expected);
}

#[test]
fn module_parameters_own_the_common_block_after_both_formal_groups() {
    let source = b"#module_parameters()(MODE := Mode.NONE) { Mode :: enum { NONE; } } next :: 1;";
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(93),
        source.as_slice().into(),
    ));
    let tree = crate::project_source_code(UnitId(93), &parsed, b"source.jai")
        .unwrap()
        .unwrap();
    let directive = child(&tree, tree.root, Role::BlockStatement(0));
    let instance = child(&tree, directive, Role::DirectiveModuleParameters);
    let program = child(&tree, directive, Role::DirectiveProgramParameters);
    let common = child(&tree, directive, Role::DirectiveCommonCode);
    for id in [tree.root, common] {
        assert_eq!(tree.node(id).unwrap().metadata, Data::Block {
            block_type: crate::code_node_data_flags::BLOCK_TYPE_DATA_DECLARATIONS
        });
    }
    let mode = child(&tree, common, Role::BlockMember(0));
    let next = child(&tree, tree.root, Role::BlockMember(0));
    assert_eq!(tree.node(mode).unwrap().kind, Kind::Enum);
    for (group, count) in [(instance, 0), (program, 1)] {
        let header = tree.node(group).unwrap();
        assert_eq!(header.kind, Kind::ProcedureHeader);
        assert_eq!(header.procedure_argument_count, count);
    }
    let formal = child(&tree, program, Role::ProcedureParameter(0));
    assert_eq!(tree.node(formal).unwrap().text.as_deref(), Some("MODE"));
    assert_eq!(tree.render_bytes(instance).unwrap(), b"()");
    assert_eq!(tree.render_bytes(program).unwrap(), b"(MODE := Mode.NONE)");
    assert_eq!(
        tree.render_bytes(common).unwrap(),
        b"{ Mode :: enum { NONE; } }"
    );
    assert_eq!(tree.render_bytes(next).unwrap(), b"next :: 1;");
}

#[test]
fn full_file_preserves_module_path_and_parameter_occurrences() {
    let source = br#"#import,dir "pkg"(Amount = 17)(); #load "foo.jai";"#;
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(93),
        source.as_slice().into(),
    ));
    let mut tree = crate::project_source_code(UnitId(93), &parsed, b"source.jai")
        .unwrap()
        .unwrap();
    assert_origins(&tree, UnitId(93), FileId(93), CodeSyntaxContextId(0));
    let import = child(&tree, tree.root, Role::BlockStatement(0));
    let load = child(&tree, tree.root, Role::BlockStatement(1));
    assert_eq!(tree.node(import).unwrap().metadata, Data::DirectiveImport {
        name: b"pkg".to_vec(),
        flags: crate::CodeDirectiveImportFlags::empty(),
        import_type: crate::CodeProvidedImportType::PathToDirectory,
    });
    assert_eq!(tree.node(load).unwrap().metadata, Data::DirectiveLoad {
        short_name: b"foo.jai".to_vec(),
        string_modifier: false,
        fully_pathed_filename: vec![],
        loaded_string: vec![],
        flags: 0,
    });
    for (id, kind, spelling, path) in [
        (
            import,
            jai_parse::DirectiveKind::Import,
            r#"#import,dir "pkg"(Amount = 17)();"#,
            b"pkg".as_slice(),
        ),
        (
            load,
            jai_parse::DirectiveKind::Load,
            r#"#load "foo.jai";"#,
            b"foo.jai",
        ),
    ] {
        let current = tree.node(id).unwrap();
        assert_eq!(current.kind, Kind::Directive(kind));
        assert_eq!(tree.render_node(id).unwrap(), spelling);
        let literal = current.child(Role::DirectivePathExpression(0)).unwrap();
        assert_eq!(
            tree.node(literal).unwrap().literal,
            Some(crate::CodeLiteralValue::String(path.to_vec()))
        );
    }
    let program = child(&tree, import, Role::DirectiveProgramParameters);
    assert_eq!(tree.render_bytes(program).unwrap(), b"()");
    let call = tree
        .node(import)
        .unwrap()
        .child(Role::DirectiveModuleParameters)
        .unwrap();
    let value = tree.arguments(call).unwrap()[0].expression;
    let AuthoredSyntax::Node(id) = tree.authored_occurrence(value).unwrap().syntax() else {
        panic!("expected a literal")
    };
    assert!(matches!(parsed.tree.node(id), V::Literal { .. }));
    tree.set_literal_s64(value, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#"#import,dir "pkg"(Amount = 42)(); #load "foo.jai";"#
    );
}
