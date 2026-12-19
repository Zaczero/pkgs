use super::*;

fn header_from_source(
    unit: UnitId,
    file: FileId,
    source: &[u8],
    syntax_context: CodeSyntaxContextId,
    note_ranges: &[TextRange],
) -> CodeTree {
    let source: std::sync::Arc<[u8]> = source.into();
    let input = jai_ir::IrFile::parse(file, source.clone());
    let (selected, row) = input.outline().declarations().next().unwrap();
    assert_eq!(row.notes(), note_ranges);
    crate::admitted_declaration_tree(
        crate::ScopeRef {
            source: unit.into(),
            file,
            scope: 0,
        },
        source.into(),
        &input,
        selected,
        syntax_context,
        true,
    )
    .expect("procedure-header projection")
    .expect("parser-owned procedure header roles")
}

#[test]
fn synthetic_procedure_header_projects_slots_without_fabricated_type_syntax() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () {}";
        let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(
            FileId(15),
            source.as_slice().into(),
        ));
        let mut tree = crate::project_source_code(UnitId(151), &parsed, b"/project/main.jai")
            .unwrap()
            .unwrap();
        let authored = tree
            .node(tree.root)
            .unwrap()
            .child(CodeChildRole::BlockMember(0))
            .unwrap();
        assert!(tree.authored_occurrence(authored).is_some());
        let range = TextRange::new(source.len(), source.len());
        let root = append_synthetic_procedure_header_nodes(
            UnitId(151),
            FileId(15),
            source,
            CodeSyntaxContextId(0),
            &SyntheticProcedureHeader {
                name: "synthetic".into(),
                range,
                parameters: vec![
                    ProcedureHeaderDeclaration {
                        name: Some("value".into()),
                        semantic_declaration_id: Some(19),
                    },
                    ProcedureHeaderDeclaration {
                        name: Some("T".into()),
                        semantic_declaration_id: Some(20),
                    },
                ],
                returns: vec![ProcedureHeaderDeclaration {
                    name: Some("result".into()),
                    semantic_declaration_id: None,
                }],
            },
            &mut tree.nodes,
        );
        tree.add_block_member(tree.root, root).unwrap();

        let header = &tree.nodes[root.0 as usize];
        assert_eq!(header.procedure_argument_count, 2);
        let slots = header
            .child_edges
            .iter()
            .map(|edge| (edge.role, &tree.nodes[edge.node.0 as usize]))
            .collect::<Vec<_>>();
        assert_eq!(
            slots
                .iter()
                .map(|(role, node)| (*role, node.text.as_deref()))
                .collect::<Vec<_>>(),
            vec![
                (CodeChildRole::ProcedureParameter(0), Some("value")),
                (CodeChildRole::ProcedureParameter(1), Some("T")),
                (CodeChildRole::ProcedureReturn(0), Some("result")),
            ]
        );
        assert_eq!(slots[0].1.semantic_declaration_id, Some(19));
        assert_eq!(slots[1].1.semantic_declaration_id, Some(20));
        assert!(
            slots
                .iter()
                .all(|(_, node)| { node.child(CodeChildRole::DeclarationType).is_none() })
        );
        assert!(tree.authored_occurrence(root).is_none());
        assert!(
            slots
                .iter()
                .all(|(_, node)| tree.authored_occurrence(node.id).is_none())
        );
        tree.validate().unwrap();
    });
}

#[test]
fn procedure_header_projection_contains_named_declarations_and_notes() {
    jai_base::run_on_compiler_stack(|| {
        let source =
            b"sample :: (a: s32, b: *Foo) -> Ret { @BodyNote return a; } @Test @Test(1, 2)";
        let notes = vec![
            TextRange::new(source.len() - 17, source.len() - 12),
            TextRange::new(source.len() - 11, source.len()),
        ];
        let tree = header_from_source(
            UnitId(152),
            FileId(15),
            source,
            CodeSyntaxContextId(4),
            &notes,
        );
        tree.validate().unwrap();
        let root = &tree.nodes[tree.root.0 as usize];
        assert_eq!(root.procedure_argument_count, 2);
        let declarations = root
            .child_edges
            .iter()
            .filter(|edge| {
                matches!(
                    edge.role,
                    CodeChildRole::ProcedureParameter(_) | CodeChildRole::ProcedureReturn(_)
                )
            })
            .map(|edge| &tree.nodes[edge.node.0 as usize])
            .collect::<Vec<_>>();
        assert_eq!(declarations.len(), 3);
        assert_eq!(
            declarations
                .iter()
                .map(|node| node.text.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("a"), Some("b"), Some("")]
        );
        assert!(declarations.iter().all(|node| {
            node.child(CodeChildRole::DeclarationType)
                .is_some_and(|child| {
                    tree.nodes[child.0 as usize].kind == CodeNodeKind::TypeInstantiation
                })
        }));
        let notes = root
            .child_edges
            .iter()
            .filter(|edge| matches!(edge.role, CodeChildRole::ProcedureHeaderNote(_)))
            .map(|edge| &tree.nodes[edge.node.0 as usize])
            .collect::<Vec<_>>();
        assert_eq!(
            notes
                .iter()
                .map(|node| node.note_text().unwrap())
                .collect::<Vec<_>>(),
            vec![Some("Test".into()), Some("Test(1, 2)".into())]
        );
        let mut malformed_note = (*notes[0]).clone();
        malformed_note.text = Some(r#"@"\q""#.into());
        assert!(matches!(
            malformed_note.note_text(),
            Err(jai_parse::StringLiteralError {
                kind: jai_parse::StringLiteralErrorKind::UnsupportedEscape { escape: b'q' },
                ..
            })
        ));
        assert_eq!(root.note_text().unwrap(), None);
        let no_return = header_from_source(
            UnitId(153),
            FileId(15),
            b"probe :: (value: s32) { }",
            CodeSyntaxContextId(4),
            &[],
        );
        assert_eq!(
            no_return.nodes[no_return.root.0 as usize].procedure_argument_count,
            1
        );
        assert_eq!(
            no_return.nodes[no_return.root.0 as usize]
                .child_edges
                .iter()
                .filter(|edge| matches!(edge.role, CodeChildRole::ProcedureParameter(_)))
                .count(),
            1
        );
        let explicit_void = header_from_source(
            UnitId(154),
            FileId(15),
            b"probe :: () -> void { }",
            CodeSyntaxContextId(4),
            &[],
        );
        assert_eq!(
            explicit_void.nodes[explicit_void.root.0 as usize].procedure_argument_count,
            0
        );
        assert_eq!(
            explicit_void.nodes[explicit_void.root.0 as usize]
                .child_edges
                .iter()
                .filter(|edge| matches!(edge.role, CodeChildRole::ProcedureParameter(_)))
                .count(),
            0
        );
    });
}

#[test]
fn procedure_header_rejects_a_missing_default_expression() {
    let source = b"sample :: (value: s32 = ) {}";
    let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(
        FileId(16),
        source.as_slice().into(),
    ));
    let [diagnostic] = parsed.tree.diagnostics() else {
        panic!("expected one missing-default error")
    };
    assert_eq!(diagnostic.code, "EXPRESSION");
    assert_eq!(diagnostic.message, "expected a default value after `=`");
    let close = b"sample :: (value: s32 = ".len();
    assert_eq!(
        diagnostic.location,
        Some((parsed.file, TextRange::new(close, close + 1)))
    );
    assert!(
        crate::project_source_code(UnitId(162), &parsed, b"sample.jai")
            .unwrap()
            .is_none()
    );
}

#[test]
fn procedure_header_keeps_the_formal_binder_type_and_default_occurrences() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"sample :: (value: s32 = 7) {}";
        let unit = UnitId(162);
        let file = FileId(16);
        let parsed =
            std::sync::Arc::new(jai_parse::parse_full_owned(file, source.as_slice().into()));
        let (slot, parameter) = parsed
            .tree
            .nodes()
            .find_map(|(id, node)| match node {
                jai_parse::NodeView::Declaration {
                    form: jai_parse::DeclForm::Parameter,
                    declaration,
                } => Some((id, declaration)),
                _ => None,
            })
            .expect("one formal parameter");
        let binder = parsed.tree.list(parameter.targets).next().unwrap();
        let ty = parameter.ty.unwrap();
        let value = parsed.tree.list(parameter.values).next().unwrap();
        let tree = crate::project_source_code(unit, &parsed, b"sample.jai")
            .unwrap()
            .unwrap();
        let header = tree
            .node(tree.root)
            .unwrap()
            .child(CodeChildRole::BlockMember(0))
            .unwrap();
        let formal = tree
            .node(header)
            .unwrap()
            .child(CodeChildRole::ProcedureParameter(0))
            .unwrap();
        let declaration = tree.node(formal).unwrap();
        let formal_type = declaration.child(CodeChildRole::DeclarationType).unwrap();
        let default = declaration
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        for (node, id) in [(formal, binder), (formal_type, ty), (default, value)] {
            let occurrence = tree.authored_occurrence(node).unwrap();
            assert!(std::ptr::eq(occurrence.parsed(), &*parsed));
            assert_eq!(occurrence.syntax(), crate::AuthoredSyntax::Node(id));
        }
        assert_eq!(
            tree.source_location(formal).unwrap().range,
            parsed.tree.span(slot)
        );
        assert_eq!(
            tree.node(formal_type).unwrap().semantic_type_syntax_range,
            Some(parsed.tree.span(ty))
        );
        assert_eq!(tree.render_node(default).unwrap(), "7");

        // The admitted header keeps locations and context without granting
        // access to syntax IDs from a different parser product.
        let context = CodeSyntaxContextId(5);
        let header = header_from_source(unit, file, source, context, &[]);
        let parameter = header
            .node(header.root)
            .unwrap()
            .child(CodeChildRole::ProcedureParameter(0))
            .unwrap();
        let default = header
            .node(parameter)
            .unwrap()
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        assert_eq!(header.render_node(default).unwrap(), "7");
        assert_eq!(
            header.source_location(default).unwrap().range,
            parsed.tree.span(value)
        );
        assert_eq!(
            header.node(default).unwrap().source.syntax_context(),
            Some(context)
        );
        assert!(header.authored_occurrence(default).is_none());
    });
}

#[test]
fn semicolon_terminated_procedure_prototype_keeps_its_formals() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"external :: (value: s64) -> s64;";
        let tree = header_from_source(UnitId(158), FileId(15), source, CodeSyntaxContextId(4), &[]);
        let root = &tree.nodes[tree.root.0 as usize];
        assert_eq!(root.procedure_argument_count, 1);
        assert_eq!(
            root.child_edges
                .iter()
                .filter(|edge| {
                    matches!(
                        edge.role,
                        CodeChildRole::ProcedureParameter(_) | CodeChildRole::ProcedureReturn(_)
                    )
                })
                .count(),
            2
        );
    });
}

#[test]
fn procedure_header_projection_keeps_inline_aggregate_return_types() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"probe :: () -> enum u8 { A; B; } { }";
        let tree = header_from_source(UnitId(159), FileId(15), source, CodeSyntaxContextId(4), &[]);
        let root = &tree.nodes[tree.root.0 as usize];
        let return_declaration = &tree.nodes[root
            .child(CodeChildRole::ProcedureReturn(0))
            .expect("inline aggregate return declaration")
            .0 as usize];
        let type_instantiation = return_declaration
            .child(CodeChildRole::DeclarationType)
            .expect("return type instantiation");

        assert_eq!(
            tree.render_node(type_instantiation).unwrap(),
            "enum u8 { A; B; }"
        );
    });
}

#[test]
fn procedure_header_recurses_into_anonymous_aggregate_type_operands() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"probe :: (pointer: *struct { item: s32; }, values: [2]union { low: s32; high: s32; }) -> enum_flags u32 { READY :: 1; } { }";
        let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(
            FileId(16),
            source.as_slice().into(),
        ));
        let tree = crate::project_source_code(UnitId(161), &parsed, b"probe.jai")
            .unwrap()
            .unwrap();
        let header = tree.nodes[tree.root.0 as usize]
            .child(CodeChildRole::BlockMember(0))
            .unwrap();
        tree.validate().unwrap();

        let pointer_formal = tree.nodes[header.0 as usize]
            .child(CodeChildRole::ProcedureParameter(0))
            .expect("pointer formal");
        let pointer_type = tree.nodes[pointer_formal.0 as usize]
            .child(CodeChildRole::DeclarationType)
            .expect("pointer type");
        let pointer_pointee = tree.nodes[pointer_type.0 as usize]
            .child(CodeChildRole::TypePointerTo)
            .expect("anonymous struct pointee TypeInstantiation");
        let struct_body = tree.nodes[pointer_pointee.0 as usize]
            .child(CodeChildRole::TypeValuedExpression)
            .expect("anonymous struct body");
        assert_eq!(
            tree.nodes[struct_body.0 as usize].kind,
            CodeNodeKind::Struct
        );

        let array_formal = tree.nodes[header.0 as usize]
            .child(CodeChildRole::ProcedureParameter(1))
            .expect("array formal");
        let array_type = tree.nodes[array_formal.0 as usize]
            .child(CodeChildRole::DeclarationType)
            .expect("array type");
        let array_element = tree.nodes[array_type.0 as usize]
            .child(CodeChildRole::TypeArrayElementType)
            .expect("anonymous union array element TypeInstantiation");
        let union_body = tree.nodes[array_element.0 as usize]
            .child(CodeChildRole::TypeValuedExpression)
            .expect("anonymous union body");
        assert_eq!(tree.nodes[union_body.0 as usize].kind, CodeNodeKind::Struct);

        let return_declaration = tree.nodes[header.0 as usize]
            .child(CodeChildRole::ProcedureReturn(0))
            .expect("anonymous enum_flags return");
        let return_type = tree.nodes[return_declaration.0 as usize]
            .child(CodeChildRole::DeclarationType)
            .expect("return TypeInstantiation");
        let enum_body = tree.nodes[return_type.0 as usize]
            .child(CodeChildRole::TypeValuedExpression)
            .expect("anonymous enum_flags body");
        assert_eq!(tree.nodes[enum_body.0 as usize].kind, CodeNodeKind::Enum);

        for (payload, keyword, role) in [
            (
                struct_body,
                jai_parse::TokenKind::Struct,
                CodeChildRole::StructDeclarationBlock,
            ),
            (
                union_body,
                jai_parse::TokenKind::Union,
                CodeChildRole::StructDeclarationBlock,
            ),
            (
                enum_body,
                jai_parse::TokenKind::EnumFlags,
                CodeChildRole::EnumMemberBlock,
            ),
        ] {
            let crate::AuthoredSyntax::Node(id) =
                tree.authored_occurrence(payload).unwrap().syntax()
            else {
                panic!("expected a type node")
            };
            let jai_parse::NodeView::Aggregate {
                keyword: actual,
                parts,
            } = parsed.tree.node(id)
            else {
                panic!("expected an aggregate")
            };
            assert_eq!(actual, keyword);
            let block = tree.nodes[payload.0 as usize].child(role).unwrap();
            let body = tree.authored_occurrence(block).unwrap();
            assert_eq!(body.syntax(), crate::AuthoredSyntax::Node(parts.body));
            assert_eq!(
                tree.nodes
                    .iter()
                    .filter(|n| tree.authored_occurrence(n.id) == Some(body))
                    .count(),
                1
            );
        }
    });
}

/// A type node's kind, spelling and operands, recursively.
fn type_shape(tree: &CodeTree, id: CodeNodeId) -> String {
    let node = &tree.nodes[id.0 as usize];
    let children = node
        .children()
        .map(|child| type_shape(tree, child))
        .collect::<Vec<_>>();
    format!("{:?}({:?}){children:?}", node.kind, node.text)
}

#[test]
fn a_header_formal_and_a_struct_literal_build_one_type_shape() {
    jai_base::run_on_compiler_stack(|| {
        for ty in ["[4]int", "[..][2]Vec", "s32"] {
            let header = format!("f :: (a: {ty}) {{ }}");
            let tree = header_from_source(
                UnitId(155),
                FileId(15),
                header.as_bytes(),
                CodeSyntaxContextId(4),
                &[],
            );
            let formal = tree.nodes[tree.root.0 as usize]
                .child(CodeChildRole::ProcedureParameter(0))
                .unwrap();
            let formal_type = tree.nodes[formal.0 as usize]
                .child(CodeChildRole::DeclarationType)
                .unwrap();

            let literal = format!("{ty}.{{}}");
            let tree_of_literal =
                crate::test_fixtures::expression(UnitId(155), FileId(15), literal.as_bytes());
            let literal_type = tree_of_literal.nodes[tree_of_literal.root.0 as usize]
                .child(CodeChildRole::StructLiteralTypeExpression)
                .unwrap();
            assert_eq!(
                type_shape(&tree, formal_type),
                type_shape(&tree_of_literal, literal_type),
                "{ty}"
            );
        }
    });
}

#[test]
fn a_header_reads_its_parameters_and_returns_by_token() {
    jai_base::run_on_compiler_stack(|| {
        let header = |source: &[u8]| {
            header_from_source(UnitId(156), FileId(15), source, CodeSyntaxContextId(4), &[])
        };
        // A `)` inside a string default does not close the parameter list.
        let quoted = header(br#"f :: (s := ")", t: int) { }"#);
        assert_eq!(
            quoted.nodes[quoted.root.0 as usize].procedure_argument_count,
            2
        );
        // The `{` of a `.{}` return default does not open the body.
        let defaulted = header(b"f :: () -> ok := false, value: Vec = .{} { }");
        let last = defaulted.nodes[defaulted.root.0 as usize]
            .child(CodeChildRole::ProcedureReturn(1))
            .unwrap();
        assert_eq!(defaulted.render_node(last).unwrap(), "value: Vec = .{}");
    });
}
