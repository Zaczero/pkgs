//! Module path occurrences belong to the quoted expression, not a loaded file.

use super::*;
use crate::{AuthoredSyntax, CodeNodeData, CodeProvidedImportType};

#[test]
fn computed_paths_keep_their_own_arguments_and_source_slots() {
    let mut tree = admitted_quote(
        r#"{ #load source_name; #import source_name; #load make_name(7); #import,string make_source(7); #load,string "source"; }"#,
    );
    let [load, import, load_call, import_call, text] = [0, 1, 2, 3, 4].map(|index| {
        let stmt = child(&tree, tree.root, Role::BlockStatement(index));
        let node = tree.node(stmt).unwrap();
        assert!(node.child(Role::DirectiveModuleParameters).is_none());
        assert!(node.child(Role::DirectiveProgramParameters).is_none());
        if index != 4 {
            assert_eq!(node.metadata.directive_path_name(), Some(b"".as_slice()));
        }
        if index == 3 {
            assert!(matches!(node.metadata, CodeNodeData::DirectiveImport {
                import_type: CodeProvidedImportType::FullText,
                ..
            }));
        }
        child(&tree, stmt, Role::DirectivePathExpression(0))
    });
    tree.set_identifier_name(load, "first".into()).unwrap();
    tree.set_identifier_name(import, "second".into()).unwrap();
    for path in [load_call, import_call] {
        assert!(
            tree.node(path)
                .unwrap()
                .child(Role::CallProcedureExpression)
                .is_some()
        );
        let value = child(&tree, path, Role::CallArgumentExpression(0));
        tree.set_literal_s64(value, 42).unwrap();
    }
    tree.set_literal_string(text, b"other".to_vec()).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#" #load first; #import second; #load make_name(42); #import,string make_source(42); #load,string "other"; "#
    );
}

#[test]
fn full_file_calls_issue_distinct_path_and_parameter_occurrences() {
    let source = br#"#import,dir /* , */ names.path("pkg")(Amount=7)();"#;
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(93),
        source.as_slice().into(),
    ));
    let mut tree = crate::project_source_code(UnitId(93), &parsed, b"source.jai")
        .unwrap()
        .unwrap();
    let import = child(&tree, tree.root, Role::BlockStatement(0));
    let path = child(&tree, import, Role::DirectivePathExpression(0));
    let instance = child(&tree, import, Role::DirectiveModuleParameters);
    let program = child(&tree, import, Role::DirectiveProgramParameters);
    for (node, text) in [
        (path, r#"names.path("pkg")"#),
        (instance, "(Amount=7)"),
        (program, "()"),
    ] {
        assert_eq!(tree.render_bytes(node).unwrap(), text.as_bytes());
        let occurrence = tree.authored_occurrence(node).unwrap();
        assert!(std::ptr::eq(occurrence.parsed(), &*parsed));
        let AuthoredSyntax::Node(id) = occurrence.syntax() else {
            panic!("expected a call")
        };
        assert!(matches!(
            parsed.tree.node(id),
            jai_parse::NodeView::Call { .. }
        ));
    }
    let nested = child(&tree, path, Role::CallArgumentExpression(0));
    let amount = child(&tree, instance, Role::CallArgumentExpression(0));
    tree.set_literal_string(nested, b"new".to_vec()).unwrap();
    tree.set_literal_s64(amount, 42).unwrap();
    assert_eq!(
        tree.render_bytes(tree.root).unwrap(),
        br#"#import,dir /* , */ names.path("new")(Amount=42)();"#
    );
}
