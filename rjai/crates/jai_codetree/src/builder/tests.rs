use super::*;

#[test]
fn extract_nodes_require_an_explicit_signed_index_and_source_operand() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"{value}";
        let mut builder = NodeBuilder::new(
            source,
            jai_base::UnitId(91),
            jai_base::FileId(91),
            CodeSyntaxContextId(0),
        );
        let root = builder.push(CodeNodeKind::Block, TextRange::new(0, source.len()), None);
        let from = builder.push_spelled(CodeNodeKind::Ident, TextRange::new(1, 6));
        let extract = builder.push(CodeNodeKind::Extract, TextRange::new(1, 6), None);
        builder.node_mut(extract).metadata = crate::CodeNodeData::Extract { index: Some(-7) };
        builder.add_child(extract, CodeChildRole::ExtractFrom, from);
        builder.add_child(root, CodeChildRole::BlockStatement(0), extract);
        let tree = builder
            .try_finish(root, CodeClassification::Block, Vec::new())
            .expect("an explicitly indexed Extract tree");
        let extract = tree.node(extract).unwrap();
        assert_eq!(extract.kind.jai_code_node_kind_name(), "EXTRACT");
        assert_eq!(extract.child(CodeChildRole::ExtractFrom), Some(from));
        assert_eq!(
            extract.metadata.field(crate::CodeNodeField::ExtractIndex),
            Some(crate::CodeNodeDataValue::Signed(-7))
        );

        let mut builder = NodeBuilder::new(
            source,
            jai_base::UnitId(92),
            jai_base::FileId(92),
            CodeSyntaxContextId(0),
        );
        let root = builder.push(CodeNodeKind::Extract, TextRange::new(0, source.len()), None);
        assert!(matches!(
            builder.try_finish(root, CodeClassification::Expression, Vec::new()),
            Err(CodeProjectionError::InvalidTree { error, .. })
                if matches!(*error, CodeTreeError::MissingExtractIndex(_))
        ));
    });
}

#[test]
fn make_varargs_nodes_preserve_fields_without_inventing_a_mode() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"values";
        let mut builder = NodeBuilder::new(
            source,
            jai_base::UnitId(93),
            jai_base::FileId(93),
            CodeSyntaxContextId(0),
        );
        let expression = builder.push_spelled(CodeNodeKind::Ident, TextRange::new(0, source.len()));
        let root = builder.push(
            CodeNodeKind::MakeVarargs,
            TextRange::new(0, source.len()),
            None,
        );
        builder.node_mut(root).metadata = crate::CodeNodeData::MakeVarargs {
            element_type: Some(Some(jai_base::TypeInfoId::Interned(37))),
            is_for_non_native_calling_convention: Some(true),
        };
        builder.add_child(root, CodeChildRole::MakeVarargsExpression(0), expression);
        let tree = builder
            .try_finish(root, CodeClassification::Expression, Vec::new())
            .expect("fully projected Make_Varargs record");
        let make = tree.node(root).unwrap();
        assert_eq!(make.kind.jai_code_node_kind_value(), 24);
        assert_eq!(
            make.metadata
                .field(crate::CodeNodeField::MakeVarargsElementType),
            Some(crate::CodeNodeDataValue::TypeInfo(Some(
                jai_base::TypeInfoId::Interned(37)
            )))
        );
        assert_eq!(
            make.metadata
                .field(crate::CodeNodeField::MakeVarargsNonNative),
            Some(crate::CodeNodeDataValue::Bool(true))
        );
        assert_eq!(
            make.children_with(|role| CodeChildRole::MakeVarargsExpression(0).same_family(role))
                .collect::<Vec<_>>(),
            vec![expression]
        );

        let mut builder = NodeBuilder::new(
            source,
            jai_base::UnitId(94),
            jai_base::FileId(94),
            CodeSyntaxContextId(0),
        );
        let root = builder.push(
            CodeNodeKind::MakeVarargs,
            TextRange::new(0, source.len()),
            None,
        );
        let tree = builder
            .try_finish(root, CodeClassification::Expression, Vec::new())
            .expect("syntax does not require checked varargs descriptions");
        let metadata = &tree.nodes[root.0 as usize].metadata;
        assert_eq!(
            metadata.field(crate::CodeNodeField::MakeVarargsElementType),
            Some(crate::CodeNodeDataValue::TypeInfo(None))
        );
        assert_eq!(
            metadata.field(crate::CodeNodeField::MakeVarargsNonNative),
            Some(crate::CodeNodeDataValue::Bool(false))
        );
    });
}

#[test]
fn code_projection_errors_display_human_causes_and_preserve_source_ranges() {
    let range = TextRange::new(0x5EED, 0xF00D);
    let cases = [
        (
            CodeProjectionError::UnclassifiedDirectiveChild {
                directive: jai_parse::DirectiveKind::Unknown,
                child_kind: CodeNodeKind::Block,
                ordinal: 0,
                range,
            },
            "The Unknown directive contains unsupported child 0 of kind BLOCK.",
        ),
        (
            CodeProjectionError::InvalidTree {
                error: Box::new(CodeTreeError::Cycle(CodeNodeId(0x5EED_C0DE))),
                range,
            },
            "The Code syntax is invalid: The Code syntax contains a cycle through owned children.",
        ),
        (
            CodeProjectionError::InvalidTree {
                error: Box::new(CodeTreeError::InvalidChildRole {
                    parent: CodeNodeId(0x5EED_C0DE),
                    kind: CodeNodeKind::Declaration,
                    role: CodeChildRole::ExtensionOperand(0xF00D),
                    location: Some(Box::new(CodeSource {
                        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(
                            0x5EED_C0DE,
                        )),
                        file: jai_base::FileId(0xF00D),
                        range,
                        origin: None,
                    })),
                }),
                range,
            },
            "The Code syntax is invalid: The DECLARATION node contains a child in a field that this syntax does not support.",
        ),
    ];

    for (error, expected) in cases {
        assert_eq!(error.to_string(), expected);
        assert_eq!(error.source_range(), range);
        let capture = crate::CaptureError::from(error);
        assert_eq!(capture.to_string(), expected);
        assert_eq!(capture.source_range(), range);
    }
}

#[test]
fn anonymous_aggregate_requires_a_body_of_its_own() {
    use jai_parse::{NodeView, TokenKind};

    // Flat aggregates own their body directly. A missing body is rejected at
    // the close of the formal, not supplied by the following procedure block.
    for (name, kind) in [
        ("struct", TokenKind::Struct),
        ("union", TokenKind::Union),
        ("enum", TokenKind::Enum),
        ("enum_flags", TokenKind::EnumFlags),
        ("interface", TokenKind::Interface),
    ] {
        let source = format!("probe :: (value: {name}) {{}}");
        let close = source.find(')').unwrap();
        let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(
            FileId(95),
            source.as_bytes().into(),
        ));
        let [diagnostic] = parsed.tree.diagnostics() else {
            panic!("expected one missing-body error for {name}")
        };
        assert_eq!(diagnostic.code, "EXPECTED");
        assert_eq!(diagnostic.message, "expected a block");
        assert_eq!(
            diagnostic.location,
            Some((parsed.file, TextRange::new(close, close + 1)))
        );
        assert!(parsed.tree.nodes().any(|(_, node)| {
            matches!(
                node,
                NodeView::Aggregate { keyword, parts }
                    if keyword == kind && matches!(parsed.tree.node(parts.body), NodeView::Missing)
            )
        }));
        assert!(
            crate::project_source_code(UnitId(95), &parsed, b"probe.jai")
                .unwrap()
                .is_none()
        );
    }
}
