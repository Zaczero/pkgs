//! Check the headers callers rely on without parsing generator bodies or loading libclang.

use jai_base::FileId;
use jai_parse::{
    DeclForm, DeclSyntax, NodeId, NodeView, Nodes, Parsed, ProcForm, ProcSyntax, TokenKind,
    parse_outline,
};

fn outline(source: &[u8]) -> Parsed<'_> {
    let parsed = parse_outline(FileId(1), source);
    if let Some(diag) = parsed.diagnostics().next() {
        panic!("{diag:?}");
    }
    parsed
}

fn only(parsed: &Parsed<'_>, nodes: Nodes) -> NodeId {
    let mut list = parsed.tree.list(nodes);
    assert_eq!(list.len(), 1);
    list.next().unwrap()
}

fn name<'a>(parsed: &'a Parsed<'_>, id: NodeId) -> &'a str {
    let NodeView::Name { token, .. } = parsed.tree.node(id) else {
        panic!("expected a simple name")
    };
    str::from_utf8(parsed.lexed.text(token)).unwrap()
}

fn procedures(parsed: &Parsed<'_>, wanted: &str) -> Vec<ProcSyntax> {
    let tree = &parsed.tree;
    tree.file_items()
        .unwrap()
        .filter_map(|id| {
            let NodeView::Declaration {
                form: DeclForm::Constant,
                declaration,
            } = tree.node(id)
            else {
                return None;
            };
            let target = tree.list(declaration.targets).next()?;
            let NodeView::Name { token, .. } = tree.node(target) else {
                return None;
            };
            if parsed.lexed.text(token) != wanted.as_bytes() {
                return None;
            }
            let NodeView::Procedure {
                form: ProcForm::Procedure,
                signature,
                ..
            } = tree.node(only(parsed, declaration.values))
            else {
                panic!("expected {wanted} definition")
            };
            Some(signature)
        })
        .collect()
}

fn parameters(parsed: &Parsed<'_>, signature: ProcSyntax) -> Vec<DeclSyntax> {
    parsed
        .tree
        .list(signature.params)
        .map(|id| {
            let NodeView::Declaration {
                form: DeclForm::Parameter,
                declaration,
            } = parsed.tree.node(id)
            else {
                panic!("expected parameter")
            };
            assert_eq!(parsed.tree.list(declaration.targets).len(), 1);
            declaration
        })
        .collect()
}

fn type_name(parsed: &Parsed<'_>, declaration: DeclSyntax) -> String {
    let ty = declaration.ty.unwrap();
    match parsed.tree.node(ty) {
        NodeView::Unary {
            op: TokenKind::Star,
            value,
        } => format!("*{}", name(parsed, value)),
        _ => name(parsed, ty).to_owned(),
    }
}

fn result_type(parsed: &Parsed<'_>, signature: ProcSyntax) -> String {
    let NodeView::Declaration {
        form: DeclForm::Return,
        declaration,
    } = parsed.tree.node(only(parsed, signature.results))
    else {
        panic!("expected result")
    };
    type_name(parsed, declaration)
}

fn assert_collector_abi(source: &[u8]) {
    let parsed = outline(source);
    let [callback]: [ProcSyntax; 1] = procedures(&parsed, "collect_child").try_into().unwrap();
    let params = parameters(&parsed, callback);
    assert_eq!(
        params.len(),
        3,
        "native collector ABI has exactly three parameters"
    );
    for (param, (binding, ty)) in params.into_iter().zip([
        ("child", "CXCursor"),
        ("parent", "CXCursor"),
        ("data", "CXClientData"),
    ]) {
        assert_eq!(name(&parsed, only(&parsed, param.targets)), binding);
        assert_eq!(type_name(&parsed, param), ty);
    }
    assert_eq!(result_type(&parsed, callback), "CXChildVisitResult");
    let NodeView::Directive { token, .. } = parsed.tree.node(only(&parsed, callback.modifiers))
    else {
        panic!("expected callback ABI")
    };
    assert_eq!(parsed.lexed.tokens().kind(token), TokenKind::DirCCall);
}

#[test]
fn native_cursor_collector_preserves_the_libclang_parameter_abi() {
    assert_collector_abi(include_bytes!(
        "../../../../modules/Bindings_Generator/libclang.jai"
    ));
}

#[test]
#[should_panic(expected = "native collector ABI has exactly three parameters")]
fn native_cursor_collector_control_detects_an_extra_private_parameter() {
    assert_collector_abi(
        b"collect_child :: (generation: *Generator_State, child: CXCursor, parent: CXCursor, \
          data: CXClientData) -> CXChildVisitResult #c_call { return .Continue; }",
    );
}

#[test]
fn private_map_insertions_parse_as_boolean_borrowed_key_operations() {
    let parsed = outline(include_bytes!(
        "../../../../modules/Bindings_Generator/maps.jai"
    ));
    let mut overloads = procedures(&parsed, "map_set")
        .into_iter()
        .map(|signature| {
            let params: [DeclSyntax; 3] = parameters(&parsed, signature).try_into().unwrap();
            assert_eq!(result_type(&parsed, signature), "bool");
            params.map(|param| type_name(&parsed, param))
        })
        .collect::<Vec<_>>();
    overloads.sort();
    assert_eq!(overloads, [["*Address_Map", "*void", "*void"], [
        "*Name_Map",
        "string",
        "*void"
    ]]);
}

#[test]
fn public_type_printer_and_private_macro_renderer_have_distinct_headers() {
    let parsed = outline(include_bytes!(
        "../../../../modules/Bindings_Generator/print.jai"
    ));
    let [public]: [ProcSyntax; 1] = procedures(&parsed, "print_type_to_builder")
        .try_into()
        .unwrap();
    let params = parameters(&parsed, public);
    assert_eq!(params.len(), 3);
    assert!(!params[2].values.is_empty());
    assert!(public.results.is_empty());
    let [private]: [ProcSyntax; 1] = procedures(&parsed, "print_macro_expression")
        .try_into()
        .unwrap();
    let params = parameters(&parsed, private);
    assert_eq!(params.len(), 7);
    assert_eq!(type_name(&parsed, params[0]), "*Generator_State");
}
