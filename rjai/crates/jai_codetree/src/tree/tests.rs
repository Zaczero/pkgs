use std::sync::Arc;

use jai_parse::{NodeId, NodeView as V, OwnedParsed};

use super::*;
use crate::test_support::{ConditionalView, assert_conditional_chains, stamped_expression_tree};
use crate::{
    AuthoredSyntax, CodeChildRole, CodeDirectiveRunFlags, CodeForFlags, CodeIfFlags,
    CodeNodeHandle, CodeProcedureFlags, CodeSyntaxContextId, CodeTreeStore,
    CodeTypeInstantiationFlags,
};

fn project(unit: UnitId, file: FileId, source: &[u8], name: &[u8]) -> (Arc<OwnedParsed>, CodeTree) {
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
    let tree = crate::project_source_code(unit, &parsed, name)
        .unwrap()
        .unwrap_or_else(|| panic!("unsupported source: {}", String::from_utf8_lossy(name)));
    (parsed, tree)
}

fn expression_in_context(
    unit: UnitId,
    file: FileId,
    source: &[u8],
    context: CodeSyntaxContextId,
) -> CodeTree {
    let (fragment, diagnostics) = jai_ir::Fragment::parse_generated_expression(
        file,
        source.into(),
        jai_ir::FragmentOrigin::Authored,
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut tree = crate::fragment_tree(
        ScopeRef {
            source: unit.into(),
            file,
            scope: 0,
        },
        &fragment,
        context,
    )
    .unwrap()
    .unwrap();
    tree.capture_scope = None;
    tree
}

fn quote_in_procedure(unit: UnitId, file: FileId, source: &[u8]) -> CodeTree {
    let ir = jai_ir::IrFile::parse(file, source.into());
    let (id, _) = ir.outline().declarations().next().unwrap();
    let body = ir.lower_procedure_body(id).unwrap();
    let mut quotes = body.expr_ids().filter_map(|id| {
        let jai_ir::ExprView::Quoted { syntax } = body.expr(id) else {
            return None;
        };
        Some(body.lower_quote(syntax).unwrap())
    });
    let quote = quotes.next().unwrap();
    assert!(quotes.next().is_none());
    let scope = ScopeRef {
        source: unit.into(),
        file,
        scope: 7,
    };
    let tree = crate::fragment_tree(scope, &quote, CodeSyntaxContextId(0))
        .unwrap()
        .unwrap();
    assert_eq!(tree.capture_scope, Some(scope));
    assert_eq!(tree.source.as_ptr(), ir.source().as_ptr());
    assert!(
        tree.nodes
            .iter()
            .all(|node| tree.authored_occurrence(node.id).is_none()),
        "replay-local syntax cannot issue full-file occurrences"
    );
    tree
}

#[test]
fn variadic_formals_keep_the_binder_outside_the_type_slot() {
    for (source, renamed) in [
        ("..items: /* .. */ int", "..other_name: /* .. */ int"),
        ("items: .. /* .. */ int", "other_name: .. /* .. */ int"),
    ] {
        let source = format!("take :: ({source}) {{}}");
        let (_, mut tree) = project(UnitId(171), FileId(171), source.as_bytes(), b"take.jai");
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
        let ty = tree
            .node(formal)
            .unwrap()
            .child(CodeChildRole::DeclarationType)
            .unwrap();
        assert_eq!(tree.render_node(header).unwrap(), source);
        assert_eq!(tree.render_node(ty).unwrap(), "..int");
        tree.set_declaration_name(formal, "other_name".into())
            .unwrap();
        assert_eq!(tree.render_node(formal).unwrap(), renamed);
        let node = &mut tree.nodes[ty.0 as usize];
        let crate::CodeNodeData::TypeInstantiation { flags, .. } = &mut node.metadata else {
            panic!("expected a type instantiation");
        };
        *flags = CodeTypeInstantiationFlags::default();
        node.presentation = crate::CodePresentation::Synthesized;
        assert_eq!(
            tree.render_node(formal).unwrap(),
            renamed.replacen("..", "", 1)
        );
    }
}

#[test]
fn snapshot_preserves_unknown_procedure_flag_bits() {
    let (_, mut tree) = project(UnitId(171), FileId(171), b"main :: () {}", b"main.jai");
    let header = tree
        .nodes
        .iter_mut()
        .find(|node| node.kind == CodeNodeKind::ProcedureHeader)
        .unwrap();
    let unknown_bit = 1u64 << 63;
    header.procedure_flags =
        CodeProcedureFlags::from_bits_retain(unknown_bit) | CodeProcedureFlags::QUICK;
    let id = header.id;
    assert_eq!(
        tree.snapshot(id).unwrap().procedure_flags.bits(),
        unknown_bit | CodeProcedureFlags::QUICK.bits()
    );
}

#[test]
fn synthesized_casts_retain_selected_mode_and_contextual_form() {
    let (_, mut tree) = project(
        UnitId(170),
        FileId(170),
        b"a :: cast,no_check(u8) 3; b :: (xx,trunc 4) & 7; c :: cast,force(s32) 5;",
        b"/project/casts.jai",
    );
    let casts = tree
        .nodes
        .iter()
        .filter(|node| node.kind == CodeNodeKind::Cast)
        .map(|node| node.id)
        .collect::<Vec<_>>();
    assert_eq!(casts.len(), 3);
    for id in &casts {
        tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
    }
    assert_eq!(tree.render_node(casts[0]).unwrap(), "cast,no_check(u8) 3");
    assert!(
        tree.render_node(tree.root)
            .unwrap()
            .contains("(xx,trunc 4) & 7")
    );
    assert_eq!(tree.render_node(casts[2]).unwrap(), "cast,force(s32) 5");
}

#[test]
fn synthesized_run_directives_retain_their_execution_modes() {
    let (_, mut tree) = project(
        UnitId(168),
        FileId(168),
        b"a :: #run,host f(); b :: #run,stallable f();",
        b"/project/run.jai",
    );
    let directives = tree
        .nodes
        .iter()
        .filter(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Run))
        .map(|node| node.id)
        .collect::<Vec<_>>();
    assert_eq!(directives.len(), 2);
    for id in &directives {
        tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
    }
    assert_eq!(tree.render_node(directives[0]).unwrap(), "#run,host f()");
    assert_eq!(
        tree.render_node(directives[1]).unwrap(),
        "#run,stallable f()"
    );
}

#[test]
fn synthesized_run_and_insert_retains_its_selected_execution_mode() {
    let (_, mut tree) = project(
        UnitId(167),
        FileId(167),
        b"#run_and_insert,host f(); #run_and_insert,host,stallable f();",
        b"/project/run-insert.jai",
    );
    let directives = tree
        .nodes
        .iter()
        .filter(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::RunAndInsert))
        .map(|node| node.id)
        .collect::<Vec<_>>();
    assert_eq!(directives.len(), 2);
    for directive in &directives {
        tree.nodes[directive.0 as usize].presentation = crate::CodePresentation::Synthesized;
    }
    assert_eq!(
        tree.render_node(directives[0]).unwrap(),
        "#run_and_insert,host f()"
    );
    assert_eq!(
        tree.render_node(directives[1]).unwrap(),
        "#run_and_insert,host,stallable f()"
    );
}

#[test]
fn run_modifier_conflicts_are_rejected_at_graph_admission() {
    let graph = |directive, mode| {
        let mut node = crate::CodeNode::unbound(
            crate::CodeNodeId(0),
            crate::CodeNodeKind::Directive(directive),
        );
        node.metadata = crate::CodeNodeData::DirectiveRun(crate::CodeRunSyntax::new(
            mode,
            CodeDirectiveRunFlags::empty(),
            Vec::new(),
        ));
        crate::CodeTree::from_syntax(node.id, vec![node]).unwrap()
    };
    let conflict = graph(
        jai_parse::DirectiveKind::Run,
        crate::CodeRunMode::HostStallable,
    );
    assert_eq!(
        conflict.validate(),
        Err(crate::CodeTreeError::InvalidRunModifiers(
            crate::CodeNodeId(0)
        ))
    );
    assert!(
        graph(jai_parse::DirectiveKind::Run, crate::CodeRunMode::Host)
            .validate()
            .is_ok()
    );
    assert!(
        graph(
            jai_parse::DirectiveKind::RunAndInsert,
            crate::CodeRunMode::HostStallable,
        )
        .validate()
        .is_ok()
    );
}

#[test]
fn synthesized_interface_retains_its_aggregate_syntax() {
    let (_, mut tree) = project(
        UnitId(169),
        FileId(169),
        b"Readable :: interface { value: s32; }",
        b"/project/interface.jai",
    );
    let interface = tree
        .nodes
        .iter()
        .find(|node| {
            matches!(node.metadata, crate::CodeNodeData::Struct {
                interface: true,
                ..
            })
        })
        .expect("interface retains its aggregate node")
        .id;
    tree.nodes[interface.0 as usize].presentation = crate::CodePresentation::Synthesized;
    assert_eq!(
        tree.render_node(interface).unwrap(),
        "Readable :: interface { value: s32; }"
    );
}

#[test]
fn shared_parser_occurrence_distinguishes_roles_across_replacement() {
    let (parsed, tree) = project(
        UnitId(171),
        FileId(171),
        b"procedure :: (first: s32, second: s32) {}\n",
        b"/project/main.jai",
    );
    let header = tree
        .node(tree.root)
        .unwrap()
        .child(CodeChildRole::BlockMember(0))
        .unwrap();
    let body = tree
        .node(header)
        .unwrap()
        .child(CodeChildRole::ProcedureHeaderBody)
        .unwrap();
    let block = tree
        .node(body)
        .unwrap()
        .child(CodeChildRole::ProcedureBodyBlock)
        .unwrap();
    let owner = syntax_node(&parsed, &tree, block);
    assert!(matches!(parsed.tree.node(owner), V::Block { .. }));
    assert_eq!(syntax_node(&parsed, &tree, body), owner);
    assert_eq!(nodes_for_syntax(&parsed, &tree, owner), [body, block]);
    let mut replacement = tree.node(block).unwrap().clone();
    replacement.presentation = crate::CodePresentation::Synthesized;
    let replaced = tree.replace_node(block, replacement).unwrap();
    assert_eq!(nodes_for_syntax(&parsed, &replaced, owner), [body]);
    assert_eq!(nodes_for_syntax(&parsed, &tree, owner), [body, block]);
}

#[test]
fn declaration_root_indexes_keep_node_roles_and_arena_order() {
    let source = b"declaration header";
    let mut builder = crate::builder::NodeBuilder::new(
        source,
        UnitId(172),
        FileId(172),
        crate::CodeSyntaxContextId(0),
    );
    let root = builder.push(
        CodeNodeKind::Block,
        jai_base::TextRange::new(0, source.len()),
        None,
    );
    let declaration = builder.push(
        CodeNodeKind::Declaration,
        jai_base::TextRange::new(0, 11),
        Some("Type".into()),
    );
    let header = builder.push(
        CodeNodeKind::ProcedureHeader,
        jai_base::TextRange::new(12, source.len()),
        Some("run".into()),
    );
    let mut tree = builder.finish(root, CodeClassification::Block, Vec::new());
    for node in [declaration, header] {
        tree.nodes[node.0 as usize].semantic_declaration_id = Some(37);
    }
    assert_eq!(
        tree.semantic_declaration_roots(&[CodeNodeKind::Declaration])[&37],
        declaration
    );
    assert_eq!(
        tree.semantic_declaration_roots(&[CodeNodeKind::ProcedureHeader])[&37],
        header
    );
    let mut repeated = tree.nodes[header.0 as usize].clone();
    repeated.id = CodeNodeId(tree.nodes.len() as u32);
    tree.nodes.push(repeated);
    assert_eq!(
        tree.semantic_declaration_roots(&[CodeNodeKind::ProcedureHeader])[&37],
        header
    );
    tree.nodes[header.0 as usize].semantic_declaration_id = Some(38);
    let refreshed = tree.semantic_declaration_roots(&[CodeNodeKind::ProcedureHeader]);
    assert_eq!(refreshed[&38], header);
    assert_eq!(refreshed[&37], tree.nodes.last().unwrap().id);
}

fn syntax_bytes(parsed: &OwnedParsed, id: NodeId) -> &[u8] {
    let range = parsed.tree.span(id);
    &parsed.source[range.start as usize..range.end as usize]
}

fn declaration_owner(parsed: &OwnedParsed, name: &str) -> NodeId {
    let mut declarations = parsed.tree.nodes().filter_map(|(id, node)| {
        let V::Declaration { form, declaration } = node else {
            return None;
        };
        parsed
            .tree
            .list(declaration.targets)
            .any(|target| {
                let (place, ..) = parsed.tree.declaration_target(target, form);
                syntax_bytes(parsed, place) == name.as_bytes()
            })
            .then_some(id)
    });
    let owner = declarations
        .next()
        .unwrap_or_else(|| panic!("no declaration `{name}`"));
    assert!(
        declarations.next().is_none(),
        "multiple declarations `{name}`"
    );
    owner
}

fn declaration_syntax(parsed: &OwnedParsed, owner: NodeId) -> jai_parse::DeclSyntax {
    let V::Declaration { declaration, .. } = parsed.tree.node(owner) else {
        panic!("not a declaration")
    };
    declaration
}

fn syntax_node(parsed: &OwnedParsed, tree: &CodeTree, node: CodeNodeId) -> NodeId {
    let origin = tree.authored_occurrence(node).expect("authored syntax");
    assert!(std::ptr::eq(origin.parsed(), parsed));
    let AuthoredSyntax::Node(id) = origin.syntax() else {
        panic!("not a node: {origin:?}")
    };
    id
}

fn nodes_for_syntax(parsed: &OwnedParsed, tree: &CodeTree, syntax: NodeId) -> Vec<CodeNodeId> {
    tree.nodes
        .iter()
        .filter_map(|node| {
            let origin = tree.authored_occurrence(node.id)?;
            (std::ptr::eq(origin.parsed(), parsed)
                && origin.syntax() == AuthoredSyntax::Node(syntax))
            .then_some(node.id)
        })
        .collect()
}

fn code_node_for_syntax(parsed: &OwnedParsed, tree: &CodeTree, syntax: NodeId) -> CodeNodeId {
    let nodes = nodes_for_syntax(parsed, tree, syntax);
    assert_eq!(nodes.len(), 1, "one Code node for {syntax:?}");
    nodes[0]
}

fn assert_aggregate_body(
    parsed: &OwnedParsed,
    tree: &CodeTree,
    payload: CodeNodeId,
    syntax: NodeId,
) {
    assert_eq!(syntax_node(parsed, tree, payload), syntax);
    let V::Aggregate { parts, .. } = parsed.tree.node(syntax) else {
        panic!("not an anonymous aggregate")
    };
    let node = tree.node(payload).unwrap();
    let role = match node.kind {
        CodeNodeKind::Enum => CodeChildRole::EnumMemberBlock,
        CodeNodeKind::Struct => CodeChildRole::StructDeclarationBlock,
        _ => panic!("not an aggregate payload"),
    };
    assert_eq!(
        node.child(role),
        Some(code_node_for_syntax(parsed, tree, parts.body))
    );
}

fn compound_properties(tree: &CodeTree, compound: CodeNodeId) -> CodeNodeId {
    assert_eq!(
        tree.nodes[compound.0 as usize].kind,
        CodeNodeKind::CompoundDeclaration
    );
    tree.nodes[compound.0 as usize]
        .child(CodeChildRole::CompoundProperties)
        .expect("compound properties")
}

fn declaration_type_payload(tree: &CodeTree, declaration: CodeNodeId) -> (CodeNodeId, CodeNodeId) {
    let type_instantiation = tree.nodes[declaration.0 as usize]
        .child(CodeChildRole::DeclarationType)
        .expect("declared type");
    assert_eq!(
        tree.nodes[type_instantiation.0 as usize].kind,
        CodeNodeKind::TypeInstantiation
    );
    let payload = tree.nodes[type_instantiation.0 as usize]
        .child(CodeChildRole::TypeValuedExpression)
        .expect("type value or anonymous aggregate payload");
    (type_instantiation, payload)
}

fn subtree_contains(tree: &CodeTree, root: CodeNodeId, target: CodeNodeId) -> bool {
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        if node == target {
            return true;
        }
        pending.extend(tree.nodes[node.0 as usize].children());
    }
    false
}

#[test]
fn source_declaration_owns_typed_and_inferred_procedure_literal_bodies() {
    for (name, source, operand) in [
        (
            "callback",
            b"main :: () { callback: (s64) -> s64 = (value: s64) -> s64 { return value * 7; }; }"
                .as_slice(),
            "7",
        ),
        (
            "add",
            b"main :: () { add := (item: s32) -> s32 { return item + 1; }; }",
            "1",
        ),
    ] {
        let (parsed, mut tree) = project(UnitId(1), FileId(1), source, b"main.jai");
        let owner = declaration_owner(&parsed, name);
        let declaration = code_node_for_syntax(&parsed, &tree, owner);
        let initializer = tree
            .node(declaration)
            .unwrap()
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        let value = parsed
            .tree
            .list(declaration_syntax(&parsed, owner).values)
            .next()
            .unwrap();
        assert_eq!(syntax_node(&parsed, &tree, initializer), value);
        assert!(tree.expression_node_ids.contains(&initializer));
        let V::Procedure { signature, .. } = parsed.tree.node(value) else {
            panic!("procedure initializer")
        };
        let header = tree.node(initializer).unwrap();
        assert_eq!(header.kind, CodeNodeKind::ProcedureHeader);
        let body = header.child(CodeChildRole::ProcedureHeaderBody).unwrap();
        let block = tree
            .node(body)
            .unwrap()
            .child(CodeChildRole::ProcedureBodyBlock)
            .unwrap();
        assert_eq!(tree.node(block).unwrap().kind, CodeNodeKind::Block);
        assert_eq!(syntax_node(&parsed, &tree, block), signature.body.unwrap());
        let ret = tree
            .node(block)
            .unwrap()
            .child(CodeChildRole::BlockStatement(0))
            .unwrap();
        assert_eq!(tree.node(ret).unwrap().kind, CodeNodeKind::Return);
        let expr = tree
            .node(ret)
            .unwrap()
            .child(CodeChildRole::ReturnArgumentExpression(0))
            .unwrap();
        let literal = tree
            .node(expr)
            .unwrap()
            .child(CodeChildRole::BinaryRight)
            .unwrap();
        assert!(tree.set_literal_s64(literal, 42).unwrap());
        assert_eq!(
            tree.render_node(tree.root).unwrap(),
            String::from_utf8_lossy(source).replace(operand, "42")
        );
    }
}
#[test]
fn source_declaration_owns_braced_conditional_initializer_body() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { result := if true { ifx true then 7 else 8 } else 9; }";
        let (parsed, tree) = project(UnitId(1), FileId(1), source, b"main.jai");
        let declaration =
            code_node_for_syntax(&parsed, &tree, declaration_owner(&parsed, "result"));
        let initializer = tree.nodes[declaration.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        let body = tree.nodes[initializer.0 as usize]
            .child(CodeChildRole::DirectiveConditionalBody)
            .unwrap();
        assert_eq!(tree.nodes[body.0 as usize].kind, CodeNodeKind::Block);
        assert!(
            tree.nodes[body.0 as usize].children().next().is_some(),
            "initializer body retains its statements"
        );
        let V::Conditional { branches, .. } =
            parsed.tree.node(syntax_node(&parsed, &tree, initializer))
        else {
            panic!("conditional initializer")
        };
        assert_eq!(syntax_node(&parsed, &tree, body), branches.yes.unwrap());
        assert!(tree.expression_node_ids.contains(&body));
    });
}

#[test]
fn run_initializer_projects_its_statement_block_before_value_checking() {
    let (parsed, mut tree) = project(
        UnitId(1),
        FileId(1),
        b"early :: #run,stallable { x := 1; }",
        b"main.jai",
    );
    let declaration = code_node_for_syntax(&parsed, &tree, declaration_owner(&parsed, "early"));
    let run = tree
        .node(declaration)
        .unwrap()
        .child(CodeChildRole::DeclarationExpression)
        .unwrap();
    let directive = tree.node(run).unwrap();
    assert_eq!(
        directive.kind,
        CodeNodeKind::Directive(jai_parse::DirectiveKind::Run)
    );
    let block = directive.child(CodeChildRole::DirectiveProcedure).unwrap();
    let V::Directive { values, .. } = parsed.tree.node(syntax_node(&parsed, &tree, run)) else {
        panic!("run directive")
    };
    assert_eq!(
        Some(syntax_node(&parsed, &tree, block)),
        parsed.tree.list(values).next_back()
    );
    assert_eq!(tree.node(block).unwrap().kind, CodeNodeKind::Block);
    assert!(tree.expression_node_ids.contains(&block));
    let binding = code_node_for_syntax(&parsed, &tree, declaration_owner(&parsed, "x"));
    assert_eq!(
        tree.node(block)
            .unwrap()
            .child(CodeChildRole::BlockStatement(0)),
        Some(binding)
    );
    let value = tree
        .node(binding)
        .unwrap()
        .child(CodeChildRole::DeclarationExpression)
        .unwrap();
    assert!(tree.set_literal_s64(value, 42).unwrap());
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "early :: #run,stallable { x := 42; }"
    );
}

#[test]
fn source_declaration_refuses_a_block_without_type_or_initializer_owner() {
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(1),
        b"value: s64 { return 7; }".as_slice().into(),
    ));
    let crate::CaptureError::Projection(error) =
        crate::project_source_code(UnitId(1), &parsed, b"main.jai")
            .expect_err("a named scalar type does not own a body")
    else {
        panic!("expected a projection error")
    };
    assert_eq!(
        *error,
        crate::CodeProjectionError::UnownedDeclarationBlock {
            range: TextRange::new(11, 24)
        }
    );
    assert_eq!(error.source_range(), TextRange::new(11, 24));
    assert_eq!(
        error.to_string(),
        "The typed declaration without an initializer contains block syntax that belongs to neither its type nor its initializer."
    );
}

#[test]
fn import_parameter_calls_retain_named_values_empty_groups_and_parser_correspondence() {
    use crate::{CodeNodeData, CodeProvidedImportType};
    let source = b"#import,dir \"pkg\"(Amount = 17)();\n";
    let (parsed, tree) = project(UnitId(182), FileId(182), source, b"/project/main.jai");
    let import = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Import))
        .unwrap();
    assert!(
        matches!(&import.metadata, CodeNodeData::DirectiveImport { name, import_type, .. }
        if name == b"pkg" && *import_type == CodeProvidedImportType::PathToDirectory)
    );
    let module = import
        .child(crate::CodeChildRole::DirectiveModuleParameters)
        .unwrap();
    let program = import
        .child(crate::CodeChildRole::DirectiveProgramParameters)
        .unwrap();
    let arguments = tree.arguments(module).unwrap();
    assert_eq!(arguments.len(), 1);
    assert_eq!(
        tree.node_text(arguments[0].name.unwrap()).unwrap(),
        "Amount"
    );
    assert!(matches!(
        tree.nodes[arguments[0].expression.0 as usize].literal,
        Some(CodeLiteralValue::Number { s64: Some(17), .. })
    ));
    let value = syntax_node(&parsed, &tree, arguments[0].expression);
    assert_eq!(syntax_bytes(&parsed, value), b"17");
    assert!(tree.arguments(program).unwrap().is_empty());
    assert_eq!(tree.render_node(module).unwrap(), "(Amount = 17)");
    assert_eq!(tree.render_node(program).unwrap(), "()");
    assert_eq!(tree.render_node(tree.root).unwrap().as_bytes(), source);
    tree.validate().unwrap();
}

#[test]
fn source_code_tree_projects_shipped_module_directives() {
    jai_base::run_on_compiler_stack(|| {
        let mut failures = Vec::new();
        for (name, source) in [
            (
                "Preload",
                include_bytes!("../../../../modules/Preload/module.jai").as_slice(),
            ),
            (
                "Basic",
                include_bytes!("../../../../modules/Basic/module.jai").as_slice(),
            ),
            (
                "Compiler",
                include_bytes!("../../../jai_compiler_schema/generated/compiler_module.jai")
                    .as_slice(),
            ),
            (
                "Runtime_Support",
                include_bytes!("../../../../modules/Runtime_Support/module.jai").as_slice(),
            ),
            (
                "String",
                include_bytes!("../../../../modules/String/module.jai").as_slice(),
            ),
            (
                "File",
                include_bytes!("../../../../modules/File/module.jai").as_slice(),
            ),
            (
                "POSIX",
                include_bytes!("../../../../modules/POSIX/module.jai").as_slice(),
            ),
            (
                "main.jai",
                b"#import \"Basic\";\n#run { value := 7; }\nmain :: () {}\n".as_slice(),
            ),
            (
                "directive-family.jai",
                br#"
#scope_file;
#scope_module;
#scope_export;
#import "Basic";
#load "other.jai";
#if true { VALUE :: 7; } else { VALUE :: 9; }
#assert true;
#assert true, "directive assertion";
#insert "Generated :: 11;";
#run { value := 13; }
Callback :: #type () -> int;
main :: () {
    name := #procedure_name;
    code := #caller_code;
    procedure := #this;
    filename := #filepath;
    #asm { nop; }
}
baked :: #bake_arguments main();
modified :: () #modify { predicate_token; } { runtime_token; }
"#
                .as_slice(),
            ),
            (
                "insert-block.jai",
                b"#insert #run { return \"Generated :: 17;\"; }\n".as_slice(),
            ),
            (
                "run-and-insert.jai",
                b"#run_and_insert { return \"Generated :: 19;\"; }\n".as_slice(),
            ),
            ("asm.jai", b"main :: () { #asm { nop; } }\n".as_slice()),
            (
                "modify.jai",
                b"procedure :: () #modify { predicate_token; } { runtime_token; }\n".as_slice(),
            ),
        ] {
            let parsed = Arc::new(jai_parse::parse_full_owned(FileId(82), source.into()));
            match crate::project_source_code(UnitId(81), &parsed, name.as_bytes()) {
                Ok(None) => {
                    failures.push(format!("{name} no tree {:?}", parsed.tree.diagnostics()))
                },
                Ok(Some(tree)) => {
                    assert_eq!(tree.render_bytes(tree.root).unwrap(), source, "{name}");
                    for node in &tree.nodes {
                        for edge in &node.child_edges {
                            assert!(
                                edge.role.valid_for(&node.kind),
                                "{name}: {:?}: {:?}",
                                node.kind,
                                edge.role
                            );
                        }
                    }
                },
                Err(error) => failures.push(format!("{name}: {error:?}")),
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    });
}

#[test]
fn braced_assert_owns_an_editable_statement_block() {
    let source = b"#assert { return true; }\n";
    let (_, mut tree) = project(UnitId(81), FileId(82), source, b"assert-block.jai");
    let directive = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Assert))
        .unwrap();
    let block = directive.child(CodeChildRole::DirectiveBlock).unwrap();
    assert_eq!(tree.node(block).unwrap().kind, CodeNodeKind::Block);
    let ret = tree
        .node(block)
        .unwrap()
        .child(CodeChildRole::BlockStatement(0))
        .unwrap();
    let value = tree
        .node(ret)
        .unwrap()
        .child(CodeChildRole::ReturnArgumentExpression(0))
        .unwrap();
    assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    assert!(tree.set_text(value, Some("false".into())).unwrap());
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "#assert { return false; }\n"
    );
}

#[test]
fn source_code_tree_refuses_unrepresentable_directive_operands_by_kind() {
    let parsed = Arc::new(jai_parse::parse_full_owned(
        FileId(82),
        b"#unknown { value := 7; }".as_slice().into(),
    ));
    let crate::CaptureError::Projection(error) =
        crate::project_source_code(UnitId(81), &parsed, b"/project/main.jai").unwrap_err()
    else {
        panic!("expected a projection error")
    };
    assert_eq!(
        *error,
        crate::CodeProjectionError::UnclassifiedDirectiveChild {
            directive: jai_parse::DirectiveKind::Unknown,
            child_kind: CodeNodeKind::Block,
            ordinal: 0,
            range: TextRange::new(9, 24),
        }
    );
}

#[test]
fn source_code_tree_retains_exact_parser_node_and_expression_identity() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"Point :: struct { x: s32; }\nmain :: () -> s32 { value := Point.{ x = 4 }; return value.x; }\n";
        let (parsed, tree) = project(UnitId(81), FileId(82), source, b"/project/source.jai");
        tree.validate().unwrap();

        // A named definition projects the declaration, not a second node for
        // its name and another for the anonymous definition inside it.
        let mut expected = parsed
            .tree
            .nodes()
            .map(|(id, _)| id)
            .collect::<jai_base::HashSet<_>>();
        expected.remove(&parsed.tree.root());
        for (_, view) in parsed.tree.nodes() {
            if let V::Declaration { declaration, .. } = view {
                for name in parsed.tree.list(declaration.targets) {
                    expected.remove(&name);
                }
                for value in parsed.tree.list(declaration.values) {
                    if matches!(
                        parsed.tree.node(value),
                        V::Aggregate { .. } | V::Procedure { .. }
                    ) {
                        expected.remove(&value);
                    }
                }
            }
        }
        let mut actual = jai_base::HashSet::default();
        let mut selectors = Vec::new();
        for node in tree.nodes.iter().filter(|node| node.id != tree.root) {
            let origin = tree.authored_occurrence(node.id).expect("authored origin");
            assert!(std::ptr::eq(origin.parsed(), &*parsed));
            let range = if let AuthoredSyntax::Selector(token) = origin.syntax() {
                selectors.push(token);
                parsed.tokens.span(token)
            } else {
                let id = syntax_node(&parsed, &tree, node.id);
                actual.insert(id);
                parsed.tree.span(id)
            };
            assert_eq!(node.source.location().unwrap().range, range);
        }
        assert_eq!(actual, expected);
        let member = parsed
            .tree
            .nodes()
            .find_map(|(_, node)| match node {
                V::Member { name, .. } => Some(name),
                _ => None,
            })
            .unwrap();
        assert_eq!(selectors, [member]);
    });
}

#[test]
fn type_query_operand_retains_its_parser_expression_occurrence() {
    let (parsed, tree) = project(
        UnitId(182),
        FileId(182),
        b"probe :: (value: type_of(other)) {}",
        b"/project/type-query.jai",
    );
    let query = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::ExpressionQuery)
        .expect("type_of expression query");
    let operand = query
        .child(CodeChildRole::ExpressionQueryOperand)
        .expect("query operand");
    assert_eq!(
        syntax_bytes(&parsed, syntax_node(&parsed, &tree, operand)),
        b"other"
    );
    assert!(tree.expression_node_ids.contains(&operand));
}

#[test]
fn captured_type_directive_rejects_redundant_stored_modifier_bits() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { captured := #code { type_value := #type,distinct int; }; }";
        let mut capture = quote_in_procedure(UnitId(107), FileId(108), source);
        capture.validate().unwrap();
        let wrapper = capture
            .nodes
            .iter()
            .find(|node| node.child(CodeChildRole::TypeDirectiveTarget).is_some())
            .unwrap();
        let id = wrapper.id;
        let crate::CodeNodeData::TypeInstantiation {
            flags: original,
            modifiers,
            ..
        } = &wrapper.metadata
        else {
            panic!("expected a type directive wrapper");
        };
        assert_eq!(modifiers.as_slice(), ["distinct"]);
        let original = *original;
        for bit in [
            CodeTypeInstantiationFlags::TYPE_DIRECTIVE_DISTINCT,
            CodeTypeInstantiationFlags::TYPE_DIRECTIVE_ISA,
        ] {
            let crate::CodeNodeData::TypeInstantiation { flags, .. } =
                &mut capture.nodes[id.0 as usize].metadata
            else {
                unreachable!("same wrapper metadata as above");
            };
            *flags = original | bit;
            assert_eq!(
                capture.validate(),
                Err(CodeTreeError::InvalidTypeDirective(id))
            );
        }
    });
}

#[test]
fn type_directive_root_keeps_its_parser_type_occurrence() {
    for source in [b"value :: #type *T;".as_slice(), b"value :: #type T;"] {
        let (parsed, tree) = project(
            UnitId(185),
            FileId(185),
            source,
            b"/project/type-directive.jai",
        );
        let owner = declaration_owner(&parsed, "value");
        let declaration = code_node_for_syntax(&parsed, &tree, owner);
        let expression = tree
            .node(declaration)
            .unwrap()
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        assert_eq!(
            tree.node(expression).unwrap().kind,
            CodeNodeKind::TypeInstantiation
        );
        let target = tree
            .node(expression)
            .unwrap()
            .child(CodeChildRole::TypeDirectiveTarget)
            .unwrap();
        assert_eq!(
            tree.node(target).unwrap().kind,
            CodeNodeKind::TypeInstantiation
        );
        let value = parsed
            .tree
            .list(declaration_syntax(&parsed, owner).values)
            .next()
            .unwrap();
        assert_eq!(syntax_node(&parsed, &tree, expression), value);
        assert!(
            matches!(parsed.tree.node(value), V::Directive { token, .. } if parsed.tokens.kind(token) == jai_parse::TokenKind::DirType)
        );
        assert!(tree.expression_node_ids.contains(&expression));
    }
}

#[test]
fn procedure_type_header_retains_its_parser_occurrence() {
    let (parsed, tree) = project(
        UnitId(186),
        FileId(186),
        b"value: (s32) -> s32;",
        b"/project/procedure-type.jai",
    );
    let owner = declaration_owner(&parsed, "value");
    let declaration = code_node_for_syntax(&parsed, &tree, owner);
    let (_, header) = declaration_type_payload(&tree, declaration);
    assert_eq!(
        tree.node(header).unwrap().kind,
        CodeNodeKind::ProcedureHeader
    );
    assert_eq!(
        Some(syntax_node(&parsed, &tree, header)),
        declaration_syntax(&parsed, owner).ty
    );
}

#[test]
fn type_application_value_retains_its_parser_expression_occurrence() {
    let (parsed, tree) = project(
        UnitId(183),
        FileId(183),
        b"N :: 1; value: Box(count = N + 1);",
        b"/project/type-application.jai",
    );
    let call = tree
        .nodes
        .iter()
        .find(|node| {
            node.kind == CodeNodeKind::ProcedureCall
                && node.child(CodeChildRole::CallArgumentName(0)).is_some()
        })
        .expect("named type application");
    let value = call
        .child(CodeChildRole::CallArgumentExpression(0))
        .expect("type application value");
    assert_eq!(
        syntax_bytes(&parsed, syntax_node(&parsed, &tree, value)),
        b"N + 1"
    );
    assert!(tree.expression_node_ids.contains(&value));
}

#[test]
fn source_projection_keeps_runtime_and_directive_else_branches_owned() {
    jai_base::run_on_compiler_stack(|| {
        struct Case {
            label: &'static str,
            source: &'static [u8],
            runtime_count: usize,
            directive_count: usize,
            body_inline: bool,
            else_inline: bool,
        }

        let cases = [
            Case {
                label: "runtime braced",
                source: b"main :: () -> s32 { if true { return 1; } else { return 2; } }\n",
                runtime_count: 1,
                directive_count: 0,
                body_inline: false,
                else_inline: false,
            },
            Case {
                label: "runtime inline",
                source: b"main :: () -> s32 { if true return 1; else return 2; }\n",
                runtime_count: 1,
                directive_count: 0,
                body_inline: true,
                else_inline: true,
            },
            Case {
                label: "runtime else-if",
                source: b"main :: () -> s32 { if true { return 1; } else if false { return 2; } else { return 3; } }\n",
                runtime_count: 2,
                directive_count: 0,
                body_inline: false,
                else_inline: true,
            },
            Case {
                label: "directive braced",
                source: b"main :: () -> s32 { #if true { return 1; } else { return 2; } }\n",
                runtime_count: 0,
                directive_count: 1,
                body_inline: false,
                else_inline: false,
            },
            Case {
                label: "directive inline",
                source: b"main :: () -> s32 { #if true return 1; else return 2; }\n",
                runtime_count: 0,
                directive_count: 1,
                body_inline: true,
                else_inline: true,
            },
            Case {
                label: "directive else-if",
                source: b"main :: () -> s32 { #if true { return 1; } else #if false { return 2; } else { return 3; } }\n",
                runtime_count: 0,
                directive_count: 2,
                body_inline: false,
                else_inline: true,
            },
        ];

        for (index, case) in cases.iter().enumerate() {
            let path = b"/project/conditional-source.jai";
            let (parsed, tree) = project(
                UnitId(181 + index as u32),
                FileId(181 + index as u32),
                case.source,
                path,
            );
            tree.validate().unwrap();
            let counts = [case.runtime_count, case.directive_count];
            assert_conditional_chains(&tree, &parsed, ConditionalView::Source, counts);
            let mut branches = parsed
                .tree
                .nodes()
                .filter_map(|(id, node)| {
                    let V::Conditional { branches, .. } = node else {
                        return None;
                    };
                    Some((id, branches))
                })
                .collect::<Vec<_>>();
            branches.sort_by_key(|(id, _)| parsed.tree.span(*id).start);
            let outer = branches.first().unwrap().1;
            let inline = |id| !matches!(parsed.tree.node(id), V::Block { .. });
            assert_eq!(
                inline(outer.yes.unwrap()),
                case.body_inline,
                "{} then-body shape",
                case.label
            );
            assert_eq!(
                inline(outer.no.unwrap()),
                case.else_inline,
                "{} else-body shape",
                case.label
            );
            for (id, _) in branches {
                let conditional = code_node_for_syntax(&parsed, &tree, id);
                let range = tree.nodes[conditional.0 as usize]
                    .source
                    .location()
                    .unwrap()
                    .range;
                assert_eq!(
                    tree.render_node(conditional).unwrap().as_bytes(),
                    &case.source[range.start as usize..range.end as usize],
                    "{} conditional rendering",
                    case.label
                );
            }

            let rendered = tree.render_node(tree.root).unwrap();
            assert_eq!(
                rendered.as_bytes(),
                case.source,
                "{} source rendering",
                case.label
            );
            let (reparsed, reparsed_tree) = project(
                UnitId(191 + index as u32),
                FileId(191 + index as u32),
                rendered.as_bytes(),
                path,
            );
            reparsed_tree.validate().unwrap();
            assert_conditional_chains(&reparsed_tree, &reparsed, ConditionalView::Source, counts);
            assert_eq!(
                reparsed_tree.render_node(reparsed_tree.root).unwrap(),
                rendered,
                "{} render/reparse round trip",
                case.label
            );
        }
    });
}

#[test]
fn basic_print_style_projects_its_anonymous_enum_flags_body_once() {
    jai_base::run_on_compiler_stack(|| {
        let source = include_bytes!("../../../../modules/Basic/module.jai");
        let (parsed, tree) = project(
            UnitId(101),
            FileId(102),
            source,
            b"/project/Basic/module.jai",
        );
        let state_flags = declaration_owner(&parsed, "state_flags");
        let syntax = declaration_syntax(&parsed, state_flags).ty.unwrap();
        assert!(matches!(parsed.tree.node(syntax), V::Aggregate {
            keyword: jai_parse::TokenKind::EnumFlags,
            ..
        }));
        let declaration = code_node_for_syntax(&parsed, &tree, state_flags);
        let (type_instantiation, payload) = declaration_type_payload(&tree, declaration);
        assert_eq!(
            tree.nodes[payload.0 as usize].kind,
            CodeNodeKind::Enum,
            "enum_flags retains the aggregate payload node"
        );
        assert_aggregate_body(&parsed, &tree, payload, syntax);

        let member = declaration_owner(&parsed, "INSIDE_DATA_STRUCTURE_PRINTING");
        let member = code_node_for_syntax(&parsed, &tree, member);
        let value = tree.nodes[member.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("enum flag value");
        assert_eq!(tree.render_node(value).unwrap(), "1");
        assert_eq!(
            tree.render_bytes(type_instantiation).unwrap(),
            syntax_bytes(&parsed, syntax)
        );
    });
}

#[test]
fn posix_siginfo_anonymous_payloads_follow_the_nested_union_struct_path_once() {
    jai_base::run_on_compiler_stack(|| {
        let source = include_bytes!("../../../../modules/POSIX/module.jai");
        let (parsed, tree) = project(
            UnitId(103),
            FileId(104),
            source,
            b"/project/POSIX/module.jai",
        );
        let mut parent = tree.root;
        for name in ["_sifields", "_sigfault", "_bounds", "_addr_bnd"] {
            let owner = declaration_owner(&parsed, name);
            let syntax = declaration_syntax(&parsed, owner).ty.unwrap();
            let declaration = code_node_for_syntax(&parsed, &tree, owner);
            assert!(
                subtree_contains(&tree, parent, declaration),
                "expected nested field {name}"
            );
            let (ty, payload) = declaration_type_payload(&tree, declaration);
            assert_eq!(
                tree.node(payload).unwrap().kind,
                CodeNodeKind::Struct,
                "siginfo_t.{name}"
            );
            assert_aggregate_body(&parsed, &tree, payload, syntax);
            assert_eq!(
                tree.render_bytes(ty).unwrap(),
                syntax_bytes(&parsed, syntax)
            );
            parent = payload;
        }
    });
}

#[test]
fn declaration_initializer_lists_keep_each_value_and_one_multi_result_call() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"pair :: () -> s64, s64 { return 31, 47; }\n\
main :: () {\n\
    first, second := 13, 17;\n\
    left, right := pair();\n\
}\n";
        let (parsed, tree) = project(
            UnitId(105),
            FileId(106),
            source,
            b"/project/multiple-values.jai",
        );
        let first_owner = declaration_owner(&parsed, "first");
        let declaration =
            compound_properties(&tree, code_node_for_syntax(&parsed, &tree, first_owner));
        let first = tree.nodes[declaration.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("first initializer value");
        let second = tree.nodes[declaration.0 as usize]
            .child(CodeChildRole::DeclarationValue(0))
            .expect("second initializer value");
        assert!(
            parsed
                .tree
                .list(declaration_syntax(&parsed, first_owner).values)
                .eq([
                    syntax_node(&parsed, &tree, first),
                    syntax_node(&parsed, &tree, second)
                ])
        );
        assert_eq!(tree.render_node(first).unwrap(), "13");
        assert_eq!(tree.render_node(second).unwrap(), "17");
        assert!(
            tree.nodes[declaration.0 as usize]
                .child(CodeChildRole::DeclarationValue(1))
                .is_none()
        );

        let left_owner = declaration_owner(&parsed, "left");
        let left = compound_properties(&tree, code_node_for_syntax(&parsed, &tree, left_owner));
        let call = tree.nodes[left.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("one multi-result initializer call");
        assert!(
            parsed
                .tree
                .list(declaration_syntax(&parsed, left_owner).values)
                .eq([syntax_node(&parsed, &tree, call)])
        );
        assert_eq!(
            tree.nodes[call.0 as usize].kind,
            CodeNodeKind::ProcedureCall
        );
        assert!(
            tree.nodes[left.0 as usize]
                .child(CodeChildRole::DeclarationValue(0))
                .is_none(),
            "one call stays one initializer expression regardless of its result count"
        );
    });
}

#[test]
fn anonymous_declared_type_projects_into_declaration_and_literal_type_views() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { value: struct { field: s32; } = .{ field = 5 }; }";
        let (parsed, tree) = project(
            UnitId(115),
            FileId(116),
            source,
            b"/project/contextual-literal.jai",
        );
        let owner = declaration_owner(&parsed, "value");
        let declaration = code_node_for_syntax(&parsed, &tree, owner);
        let (_, declaration_payload) = declaration_type_payload(&tree, declaration);
        assert_aggregate_body(
            &parsed,
            &tree,
            declaration_payload,
            declaration_syntax(&parsed, owner).ty.unwrap(),
        );

        let literal = tree.nodes[declaration.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("contextual struct literal");
        let literal_type = tree.nodes[literal.0 as usize]
            .child(CodeChildRole::StructLiteralTypeExpression)
            .expect("literal's contextual type");
        assert_eq!(
            tree.node(literal_type).unwrap().kind,
            CodeNodeKind::TypeInstantiation
        );
        let literal_payload = tree.nodes[literal_type.0 as usize]
            .child(CodeChildRole::TypeValuedExpression)
            .expect("anonymous struct literal type value");
        assert_eq!(
            tree.nodes[literal_payload.0 as usize].kind,
            CodeNodeKind::Type
        );
        assert!(
            tree.authored_occurrence(literal_payload).is_none(),
            "the contextual type view must not create a second owner for the declaration body"
        );
        assert_eq!(tree.render_bytes(tree.root).unwrap(), source);
    });
}

#[test]
fn captured_declaration_initializer_lists_keep_capture_domain_and_child_paths() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { captured := #code { first, second := 19, 23; field: *struct { item: s32; }; type_value := #type struct { nested: s32; }; }; }";
        let (parsed, tree) = project(UnitId(107), FileId(108), source, b"/project/capture.jai");
        let declaration =
            code_node_for_syntax(&parsed, &tree, declaration_owner(&parsed, "captured"));
        let quote = tree
            .node(declaration)
            .unwrap()
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        let payload = tree
            .node(quote)
            .unwrap()
            .child(CodeChildRole::DirectiveExpression)
            .unwrap();
        let capture = quote_in_procedure(UnitId(107), FileId(108), source);
        capture.validate().unwrap();
        assert_eq!(
            tree.render_bytes(payload).unwrap(),
            capture.render_bytes(capture.root).unwrap()
        );

        // Both views have the same editable paths, but only the retained
        // full parse can issue a syntax identity at each occurrence.
        let mut pending = vec![(payload, capture.root)];
        while let Some((source_id, capture_id)) = pending.pop() {
            let original = tree.node(source_id).unwrap();
            let detached = capture.node(capture_id).unwrap();
            assert_eq!(original.kind, detached.kind);
            assert_eq!(original.source.location(), detached.source.location());
            assert_eq!(original.child_edges.len(), detached.child_edges.len());
            for edge in &original.child_edges {
                pending.push((edge.node, detached.child(edge.role).unwrap()));
            }
        }
        let [first_member, field, type_value] = ["first", "field", "type_value"].map(|name| {
            let owner = declaration_owner(&parsed, name);
            let node = code_node_for_syntax(&parsed, &tree, owner);
            assert!(subtree_contains(&tree, payload, node));
            node
        });
        let values = tree.node(compound_properties(&tree, first_member)).unwrap();
        let first = values.child(CodeChildRole::DeclarationExpression).unwrap();
        let second = values.child(CodeChildRole::DeclarationValue(0)).unwrap();
        assert_eq!(tree.render_node(first).unwrap(), "19");
        assert_eq!(tree.render_node(second).unwrap(), "23");
        let declaration = declaration_syntax(&parsed, syntax_node(&parsed, &tree, first_member));
        assert!(parsed.tree.list(declaration.values).eq([
            syntax_node(&parsed, &tree, first),
            syntax_node(&parsed, &tree, second)
        ]));

        let field_type = tree
            .node(field)
            .unwrap()
            .child(CodeChildRole::DeclarationType)
            .unwrap();
        let pointee = tree
            .node(field_type)
            .unwrap()
            .child(CodeChildRole::TypePointerTo)
            .unwrap();
        let body = tree
            .node(pointee)
            .unwrap()
            .child(CodeChildRole::TypeValuedExpression)
            .unwrap();
        let V::Unary {
            op: jai_parse::TokenKind::Star,
            value,
        } = parsed.tree.node(syntax_node(&parsed, &tree, field_type))
        else {
            panic!("expected a pointer")
        };
        assert_aggregate_body(&parsed, &tree, body, value);

        let ty = tree
            .node(type_value)
            .unwrap()
            .child(CodeChildRole::DeclarationExpression)
            .unwrap();
        assert_eq!(tree.node(ty).unwrap().kind, CodeNodeKind::TypeInstantiation);
        let target = tree
            .node(ty)
            .unwrap()
            .child(CodeChildRole::TypeDirectiveTarget)
            .unwrap();
        let type_body = tree
            .node(target)
            .unwrap()
            .child(CodeChildRole::TypeValuedExpression)
            .unwrap();
        let V::Directive { token, values } = parsed.tree.node(syntax_node(&parsed, &tree, ty))
        else {
            panic!("type directive")
        };
        assert_eq!(parsed.tokens.kind(token), jai_parse::TokenKind::DirType);
        assert_aggregate_body(
            &parsed,
            &tree,
            type_body,
            parsed.tree.list(values).next().unwrap(),
        );
    });
}

#[test]
fn for_iterator_roles_are_distinct_scalar_fields() {
    let roles = [
        CodeChildRole::ForValueDeclaration,
        CodeChildRole::ForIndexDeclaration,
        CodeChildRole::ForValueIdentifier,
        CodeChildRole::ForIndexIdentifier,
    ];
    for (position, role) in roles.into_iter().enumerate() {
        assert!(role.valid_for(&CodeNodeKind::For));
        assert_eq!(role.with_index(position as u32), None);
        assert!(roles[..position].iter().all(|other| *other != role));
    }
}

#[test]
fn captured_for_renders_a_shared_iterator_source_span_once() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { loop := #code { for item: values { value := 1; } }; }\n";
        let mut tree = quote_in_procedure(UnitId(109), FileId(109), source);
        tree.validate().unwrap();

        let for_node = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::For)
            .expect("captured Code_For");
        let declaration = for_node
            .child(CodeChildRole::ForValueDeclaration)
            .expect("iterator declaration");
        let identifier = for_node
            .child(CodeChildRole::ForValueIdentifier)
            .expect("iterator identifier view");
        assert_eq!(
            tree.nodes[declaration.0 as usize]
                .source
                .location()
                .unwrap()
                .range,
            tree.nodes[identifier.0 as usize]
                .source
                .location()
                .unwrap()
                .range,
            "both public fields describe the source binding"
        );

        let range = tree.nodes[tree.root.0 as usize]
            .source
            .location()
            .unwrap()
            .range;
        assert_eq!(
            tree.render_node(tree.root).unwrap().as_bytes(),
            &source[range.start as usize..range.end as usize],
            "the shared source span is rendered once"
        );
        tree.set_declaration_name(declaration, "entry".into())
            .unwrap();
        assert!(
            tree.render_node(tree.root)
                .unwrap()
                .contains("for entry: values"),
            "editing the declaration changes the shared iterator spelling"
        );
    });
}

#[test]
fn declaration_rejects_extension_operand_instead_of_weakening_role_validation() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { value: s32 = 7; }";
        let (parsed, mut tree) = project(
            UnitId(109),
            FileId(110),
            source,
            b"/project/malformed-role.jai",
        );
        let owner = declaration_owner(&parsed, "value");
        let declaration = code_node_for_syntax(&parsed, &tree, owner);
        let type_edge = tree.nodes[declaration.0 as usize]
            .child_edges
            .iter_mut()
            .find(|edge| edge.role == CodeChildRole::DeclarationType)
            .expect("DeclarationType edge");
        type_edge.role = CodeChildRole::ExtensionOperand(0);

        match tree
            .validate()
            .expect_err("Declaration cannot own an extension edge")
        {
            CodeTreeError::InvalidChildRole {
                parent,
                kind,
                role,
                location: source,
            } => {
                assert_eq!(parent, declaration);
                assert_eq!(kind, CodeNodeKind::Declaration);
                assert_eq!(role, CodeChildRole::ExtensionOperand(0));
                assert_eq!(
                    source.unwrap().range,
                    tree.nodes[declaration.0 as usize]
                        .source
                        .location()
                        .unwrap()
                        .range
                );
            },
            error => panic!("expected exact InvalidChildRole, got {error:?}"),
        }
    });
}

#[test]
fn anonymous_type_and_initializer_edits_render_and_reparse_with_siblings_intact() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () {\n\
    state_flags: enum_flags u32 {\n\
        INSIDE :: 1;\n\
    };\n\
    first, second := 13, 17;\n\
}\n";
        let (parsed, mut tree) = project(
            UnitId(111),
            FileId(112),
            source,
            b"/project/edited-aggregate.jai",
        );
        let state_flags_owner = declaration_owner(&parsed, "state_flags");
        let member_owner = declaration_owner(&parsed, "INSIDE");
        let values_owner = declaration_owner(&parsed, "first");
        let state_flags = code_node_for_syntax(&parsed, &tree, state_flags_owner);
        let member = code_node_for_syntax(&parsed, &tree, member_owner);
        let values = compound_properties(&tree, code_node_for_syntax(&parsed, &tree, values_owner));
        let value = tree.nodes[member.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("anonymous enum member value");
        let second = tree.nodes[values.0 as usize]
            .child(CodeChildRole::DeclarationValue(0))
            .expect("second declaration value");
        tree.set_text(value, Some("2".into())).unwrap();
        tree.set_text(second, Some("29".into())).unwrap();
        tree.validate().unwrap();

        let rendered = tree.render_node(tree.root).unwrap();
        assert!(rendered.contains("INSIDE :: 2;"));
        assert!(rendered.contains("first, second := 13, 29;"));
        let (reparsed, reparsed_tree) = project(
            UnitId(113),
            FileId(114),
            rendered.as_bytes(),
            b"/project/edited-aggregate.jai",
        );
        let reparsed_member = code_node_for_syntax(
            &reparsed,
            &reparsed_tree,
            declaration_owner(&reparsed, "INSIDE"),
        );
        let reparsed_value = reparsed_tree.nodes[reparsed_member.0 as usize]
            .child(CodeChildRole::DeclarationExpression)
            .expect("reparsed enum member value");
        assert_eq!(reparsed_tree.render_node(reparsed_value).unwrap(), "2");
        let reparsed_values = code_node_for_syntax(
            &reparsed,
            &reparsed_tree,
            declaration_owner(&reparsed, "first"),
        );
        let reparsed_second = reparsed_tree.nodes
            [compound_properties(&reparsed_tree, reparsed_values).0 as usize]
            .child(CodeChildRole::DeclarationValue(0))
            .expect("reparsed second declaration value");
        assert_eq!(reparsed_tree.render_node(reparsed_second).unwrap(), "29");
        assert!(
            reparsed_tree
                .nodes
                .iter()
                .any(|node| node.kind == CodeNodeKind::Enum)
        );
        assert!(
            tree.nodes[state_flags.0 as usize]
                .child(CodeChildRole::DeclarationType)
                .is_some()
        );
    });
}

#[test]
fn source_code_for_range_exposes_its_endpoint_roles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { for 2..5 { } }";
        let (_, tree) = project(UnitId(85), FileId(86), source, b"/project/range-for.jai");
        tree.validate().unwrap();
        let for_node = tree
            .nodes
            .iter()
            .find(|node| node.kind == crate::CodeNodeKind::For)
            .expect("for node");
        let low = for_node
            .child(crate::CodeChildRole::ForIterationLeft)
            .expect("range lower endpoint");
        let high = for_node
            .child(crate::CodeChildRole::ForIterationRight)
            .expect("range upper endpoint");
        assert_eq!(tree.render_node(low).unwrap(), "2");
        assert_eq!(tree.render_node(high).unwrap(), "5");
        assert!(
            for_node
                .child(crate::CodeChildRole::ForBlock)
                .is_some_and(
                    |block| tree.nodes[block.0 as usize].kind == crate::CodeNodeKind::Block
                )
        );
    });
}

#[test]
fn synthesized_control_forms_retain_their_selected_syntax() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { for value, index: items { } if ready { } }";
        let (_, mut tree) = project(
            UnitId(85),
            FileId(86),
            source,
            b"/project/synthesized-control.jai",
        );
        let for_id = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::For)
            .unwrap()
            .id;
        let if_id = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::If)
            .unwrap()
            .id;
        tree.nodes[for_id.0 as usize].presentation = crate::CodePresentation::Synthesized;
        tree.nodes[if_id.0 as usize].presentation = crate::CodePresentation::Synthesized;
        if let crate::CodeNodeData::For { flags, .. } = &mut tree.nodes[for_id.0 as usize].metadata
        {
            *flags = CodeForFlags::POINTER | CodeForFlags::REVERSE;
        } else {
            panic!("expected for metadata");
        }
        assert_eq!(
            tree.render_node(for_id).unwrap(),
            "for * < value, index: items { }"
        );
        if let crate::CodeNodeData::If { flags, .. } = &mut tree.nodes[if_id.0 as usize].metadata {
            *flags = CodeIfFlags::IS_STATIC | CodeIfFlags::IS_IFX;
        } else {
            panic!("expected if metadata");
        }
        assert_eq!(tree.render_node(if_id).unwrap(), "#ifx ready { }");
    });
}

#[test]
fn synthesized_for_retains_v2_and_explicit_expander_selection() {
    jai_base::run_on_compiler_stack(|| {
        let (_, mut tree) = project(
            UnitId(166),
            FileId(166),
            b"main :: () { for #v2 :looping *< value, index: items { } }",
            b"/project/selected-for.jai",
        );
        let id = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::For)
            .unwrap()
            .id;
        tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
        assert_eq!(
            tree.render_node(id).unwrap(),
            "for #v2 :looping * < value, index: items { }"
        );
    });
}

#[test]
fn push_context_keeps_implicit_values_distinct_from_deferred_scope() {
    jai_base::run_on_compiler_stack(|| {
        for (statement, value, scoped) in [
            ("push_context { return; }", None, true),
            (
                "push_context defer_pop { return; }",
                Some("defer_pop"),
                true,
            ),
            ("push_context,unknown context {}", Some("context"), true),
            ("push_context,defer_pop;", None, false),
            ("push_context,defer_pop ctx;", Some("ctx"), false),
        ] {
            let source = format!("f :: () #c_call {{ {statement} }}");
            let (_, mut tree) = project(
                UnitId(87),
                FileId(88),
                source.as_bytes(),
                b"/project/push-context.jai",
            );
            tree.validate().unwrap();
            let push = tree
                .nodes
                .iter()
                .find(|node| node.kind == CodeNodeKind::PushContext)
                .unwrap();
            assert_eq!(
                push.child(CodeChildRole::PushContextValue)
                    .map(|id| tree.render_node(id).unwrap())
                    .as_deref(),
                value
            );
            assert_eq!(
                push.child(CodeChildRole::PushContextBlock).is_some(),
                scoped
            );
            let id = push.id;
            assert_eq!(tree.render_node(id).unwrap(), statement);
            tree.nodes[id.0 as usize].presentation = crate::CodePresentation::Synthesized;
            assert_eq!(tree.render_node(id).unwrap(), statement);
        }
    });
}

#[test]
fn source_code_push_context_exposes_value_and_block_roles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () { push_context context { result := 1; } }";
        let (_, tree) = project(UnitId(87), FileId(88), source, b"/project/push-context.jai");
        tree.validate().unwrap();
        let push_context = tree
            .nodes
            .iter()
            .find(|node| node.kind == crate::CodeNodeKind::PushContext)
            .expect("push_context node");
        let value = push_context
            .child(crate::CodeChildRole::PushContextValue)
            .expect("context expression");
        let block = push_context
            .child(crate::CodeChildRole::PushContextBlock)
            .expect("context body");
        assert_eq!(tree.render_node(value).unwrap(), "context");
        assert_eq!(
            tree.nodes[block.0 as usize].kind,
            crate::CodeNodeKind::Block
        );
    });
}

#[test]
fn source_code_tree_projects_nested_code_capture_from_its_capture_owner() {
    jai_base::run_on_compiler_stack(|| {
        let source =
            b"outer := #code { nested := #code { local := 1; return local; }; return #insert nested; };";
        let (parsed, tree) = project(UnitId(83), FileId(84), source, b"/project/nested-code.jai");
        tree.validate().unwrap();

        let code_directives = tree
            .nodes
            .iter()
            .filter(|node| {
                node.kind == crate::CodeNodeKind::Directive(jai_parse::DirectiveKind::Code)
            })
            .collect::<Vec<_>>();
        assert_eq!(code_directives.len(), 2, "each Code payload projects once");
        let mut parent = tree.root;
        for name in ["outer", "nested"] {
            let owner = declaration_owner(&parsed, name);
            let binding = code_node_for_syntax(&parsed, &tree, owner);
            assert!(subtree_contains(&tree, parent, binding));
            let expression = tree
                .node(binding)
                .unwrap()
                .child(CodeChildRole::DeclarationExpression)
                .unwrap();
            assert!(code_directives.iter().any(|node| node.id == expression));
            let directive = parsed
                .tree
                .list(declaration_syntax(&parsed, owner).values)
                .next()
                .unwrap();
            assert_eq!(syntax_node(&parsed, &tree, expression), directive);
            let V::Directive { values, .. } = parsed.tree.node(directive) else {
                panic!("nested #code")
            };
            parent = tree
                .node(expression)
                .unwrap()
                .child(CodeChildRole::DirectiveExpression)
                .unwrap();
            assert_eq!(tree.node(parent).unwrap().kind, CodeNodeKind::Block);
            assert_eq!(
                syntax_node(&parsed, &tree, parent),
                parsed.tree.list(values).next().unwrap()
            );
        }
        let local = code_node_for_syntax(&parsed, &tree, declaration_owner(&parsed, "local"));
        assert!(subtree_contains(&tree, parent, local));
    });
}

#[test]
fn local_enclosing_load_handles_are_validated_and_closed_outside_a_subtree() {
    let source = b"#load \"child.jai\";\nmain :: () {}\n";
    let (_, mut tree) = project(UnitId(81), FileId(82), source, b"/project/main.jai");
    let load = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Load))
        .unwrap()
        .id;
    let procedure = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::ProcedureHeader)
        .unwrap()
        .id;
    tree.nodes[procedure.0 as usize].enclosing_load = Some(crate::CodeNodeReference::Local(load));
    tree.validate().unwrap();

    let extracted = tree.extract_subgraph(procedure).unwrap();
    let Some(CodeNodeReference::Local(mapped)) =
        extracted.nodes[extracted.root.0 as usize].enclosing_load
    else {
        panic!("lost enclosing load")
    };
    assert_eq!(
        extracted.node(mapped).unwrap().kind,
        tree.node(load).unwrap().kind
    );
    assert_eq!(
        extracted.render_node(mapped).unwrap(),
        tree.render_node(load).unwrap()
    );

    tree.nodes[procedure.0 as usize].enclosing_load =
        Some(crate::CodeNodeReference::Local(CodeNodeId(u32::MAX)));
    assert!(matches!(
        tree.validate(),
        Err(CodeTreeError::UnknownNode(CodeNodeId(u32::MAX)))
    ));
}

#[test]
fn nested_replacement_invalidates_ancestors_but_not_untouched_nodes() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"f(1 + x)", 81);
        let child = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some("1"))
            .unwrap()
            .id;
        let sibling = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some("x"))
            .unwrap()
            .id;
        let parent = tree
            .nodes
            .iter()
            .find(|node| node.child_edges.iter().any(|edge| edge.node == child))
            .unwrap()
            .id;
        let immutable = tree
            .replace_node(child, CodeNode {
                text: Some("2".into()),
                ..tree.nodes[child.0 as usize].clone()
            })
            .unwrap();
        assert!(immutable.nodes[child.0 as usize].type_info_id.is_none());
        assert!(immutable.nodes[parent.0 as usize].type_info_id.is_none());
        assert!(immutable.nodes[tree.root.0 as usize].type_info_id.is_none());
        assert!(immutable.root_type.is_none());
        assert_eq!(
            immutable.nodes[sibling.0 as usize].type_info_id,
            Some(jai_base::TypeInfoId::Interned(100 + sibling.0))
        );
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let next = store
            .edit(version, child, CodeNode {
                text: Some("2".into()),
                ..tree.nodes[child.0 as usize].clone()
            })
            .unwrap();
        let edited = store.published(next).unwrap();

        for id in [child, parent, tree.root] {
            assert!(
                edited.nodes[id.0 as usize].type_info_id.is_none(),
                "changed projection retained Type_Info for {id:?}"
            );
            assert!(
                edited.semantic_expression_id(id).is_none(),
                "changed projection retained semantic identity for {id:?}"
            );
            assert!(
                !edited.expression_node_ids.contains(&id),
                "changed projection retained an expression slot for {id:?}"
            );
        }
        assert!(edited.root_type.is_none());
        assert_eq!(
            edited.nodes[sibling.0 as usize].type_info_id,
            Some(jai_base::TypeInfoId::Interned(100 + sibling.0))
        );
        assert_eq!(
            edited.semantic_expression_id(sibling),
            Some(200 + sibling.0)
        );
        assert!(edited.expression_node_ids.contains(&sibling));
        assert_eq!(
            store
                .render(CodeNodeHandle {
                    version: next,
                    node: tree.root
                })
                .unwrap(),
            "f(2 + x)"
        );
    });
}

#[test]
fn provider_declaration_anchor_survives_extraction_and_an_unrelated_edit() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(\"\xff\", 1 + x)";
        let mut tree = crate::test_fixtures::expression(UnitId(84), FileId(84), source);
        let owner = CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: UnitId(84),
                instance: jai_base::UnitInstanceFingerprint([84; 32]),
            }),
            file: FileId(84),
            revision: jai_base::SourceRevision(7),
        };
        let anchor = crate::CodeProviderDeclaration {
            source_issuance: None,
            owner,
            declaration: 19,
            declaration_fingerprint: [31; 32],
        };
        let name = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::Ident && node.text.as_deref() == Some("x"))
            .unwrap()
            .id;
        tree.nodes[name.0 as usize].semantic_provider_declaration = Some(anchor);

        let (rendered, rendered_anchors) = tree
            .render_node_with_provider_declarations(tree.root)
            .unwrap();
        assert_eq!(rendered, "f(\"�\", 1 + x)");
        let rendered_anchor = rendered_anchors
            .iter()
            .find(|rendered_anchor| rendered_anchor.declaration == anchor)
            .expect("rendered provider anchor");
        assert_eq!(rendered_anchor.node, name);
        assert_eq!(
            &rendered[rendered_anchor.range.start as usize..rendered_anchor.range.end as usize],
            "x"
        );
        let (raw, origins) = tree.render_bytes_with_origins(tree.root).unwrap();
        assert_eq!(raw, source);
        let provider = origins.providers.iter().find(|p| p.node == name).unwrap();
        let lexical = origins.names.iter().find(|p| p.node == name).unwrap();
        assert_eq!(provider.declaration, anchor);
        assert_eq!(provider.range, lexical.range);
        assert_eq!(lexical.range.end + 1, raw.len() as u32);
        assert_eq!(
            &raw[lexical.range.start as usize..lexical.range.end as usize],
            b"x"
        );

        let extracted = tree.extract_subgraph(tree.root).unwrap();
        assert_eq!(
            extracted
                .nodes
                .iter()
                .find(|node| node.text.as_deref() == Some("x"))
                .and_then(|node| node.semantic_provider_declaration),
            Some(anchor),
            "compiler_get_code extraction keeps the exact provider declaration"
        );

        let sibling = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some("1"))
            .unwrap()
            .id;
        let mut sibling_edit = tree.clone();
        sibling_edit
            .set_text(sibling, Some("100".to_owned()))
            .unwrap();
        assert_eq!(
            sibling_edit.nodes[name.0 as usize].semantic_provider_declaration,
            Some(anchor),
            "editing an unrelated sibling keeps the anchored name"
        );
        let (rendered, anchors) = sibling_edit
            .render_node_with_provider_declarations(sibling_edit.root)
            .unwrap();
        assert_eq!(rendered, "f(\"�\", 100 + x)");
        let range = anchors
            .iter()
            .find_map(|rendered_anchor| {
                if rendered_anchor.declaration == anchor {
                    assert_eq!(rendered_anchor.node, name);
                }
                (rendered_anchor.declaration == anchor).then_some(rendered_anchor.range)
            })
            .expect("edited Code retains the provider anchor range");
        assert_eq!(&rendered[range.start as usize..range.end as usize], "x");
        let mut store = crate::CodeTreeStore::new();
        let published = store.publish(tree).unwrap();
        let mut renamed = published.copy_with_sources().unwrap();
        renamed
            .set_identifier_name(name, "renamed".to_owned())
            .unwrap();
        let (rendered, origins) = renamed.render_node_with_origins(renamed.root).unwrap();
        assert_eq!(rendered, "f(\"�\", 1 + renamed)");
        assert!(
            origins
                .providers
                .iter()
                .all(|provider| provider.node != name),
            "respelling clears the selected provider without erasing lexical correspondence"
        );
        for spelling in ["f", "renamed"] {
            let occurrence = origins
                .names
                .iter()
                .find(|occurrence| {
                    &rendered[occurrence.range.start as usize..occurrence.range.end as usize]
                        == spelling
                })
                .expect("both anchored and unanchored identifiers retain their lexical occurrence");
            let (source, original) = renamed.lexical_origin(occurrence.node).unwrap();
            assert_eq!(
                source.node(original).unwrap().text.as_deref(),
                Some(if spelling == "renamed" { "x" } else { "f" }),
            );
        }
    });
}

#[test]
fn operator_type_mutation_renders_and_extracts_the_updated_expression() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"left + right";
        let tree = crate::test_fixtures::expression(UnitId(82), FileId(82), source);
        let root = tree.root;
        let node = &tree.nodes[root.0 as usize];
        assert_eq!(node.kind, CodeNodeKind::BinaryOperator);
        assert_eq!(node.operator_type, Some(u32::from(b'+')));

        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let handle = CodeNodeHandle {
            version,
            node: root,
        };
        store
            .set_operator_type(handle, u32::from(b'-'))
            .expect("edit operator type");

        assert_eq!(
            store.published(version).unwrap().render_node(root).unwrap(),
            "left + right",
            "editing the view must not change its published base"
        );
        let edited = store.live(version).expect("editable view");
        assert_eq!(edited.render_node(root).unwrap(), "left - right");
        let extracted = edited
            .extract_subgraph(root)
            .expect("extract edited expression");
        assert_eq!(
            extracted.render_node(extracted.root).unwrap(),
            "left - right"
        );
        assert_eq!(
            extracted.nodes[extracted.root.0 as usize].operator_type,
            Some(u32::from(b'-'))
        );
    });
}

#[test]
fn edited_subscript_operator_renders_binary_dot_without_losing_operands() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"widget[selected]";
        let tree = crate::test_fixtures::expression(UnitId(84), FileId(84), source);
        let root = tree.root;
        let node = &tree.nodes[root.0 as usize];
        assert_eq!(node.kind, CodeNodeKind::Subscript);
        assert_eq!(
            node.operator_type,
            Some(jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT)
        );
        assert!(node.child(CodeChildRole::BinaryLeft).is_some());
        assert!(node.child(CodeChildRole::BinaryRight).is_some());

        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let handle = CodeNodeHandle {
            version,
            node: root,
        };
        store
            .set_operator_type(handle, u32::from(b'.'))
            .expect("Code_Binary_Operator exposes a writable operator_type");
        assert_eq!(
            store.live(version).unwrap().render_node(root).unwrap(),
            "widget . selected"
        );
        let copied = store
            .live(version)
            .unwrap()
            .extract_subgraph(root)
            .expect("copy edited operation");
        assert_eq!(
            copied.nodes[copied.root.0 as usize].kind,
            CodeNodeKind::Subscript,
            "the internal source shape is retained separately from its public tag"
        );
        assert_eq!(
            copied.nodes[copied.root.0 as usize].operator_type,
            Some(u32::from(b'.'))
        );
        assert!(
            copied.nodes[copied.root.0 as usize]
                .child(CodeChildRole::BinaryLeft)
                .is_some()
        );
        assert!(
            copied.nodes[copied.root.0 as usize]
                .child(CodeChildRole::BinaryRight)
                .is_some()
        );
    });
}

#[test]
fn postfix_dereference_is_a_unary_operator_and_preserves_its_spelling() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"value.*";
        let tree = crate::test_fixtures::expression(UnitId(83), FileId(83), source);
        let node = &tree.nodes[tree.root.0 as usize];
        assert_eq!(node.kind, CodeNodeKind::UnaryOperator);
        assert_eq!(
            node.operator_type,
            Some(jai_parse::compiler_postfix_dereference_operator_type())
        );
        assert_eq!(tree.render_node(tree.root).unwrap(), "value.*");
    });
}

#[test]
fn immutable_replacement_noop_preserves_metadata() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"answer", 82);
        let next = tree
            .replace_node(tree.root, tree.nodes[tree.root.0 as usize].clone())
            .unwrap();
        assert_eq!(next.nodes, tree.nodes);
        assert_eq!(next.semantic_expression_ids, tree.semantic_expression_ids);
        assert_eq!(next.expression_node_ids, tree.expression_node_ids);
        assert_eq!(next.root_type, tree.root_type);
    });
}

#[test]
fn validation_rejects_cycles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () {}";
        let mut tree = crate::procedure_header_graph(
            UnitId(90),
            FileId(9),
            source,
            Some(b"/project/main.jai"),
        );
        tree.nodes[0].child_edges.push(crate::CodeNodeChild {
            modifier: Default::default(),
            role: crate::CodeChildRole::BlockStatement(0),
            node: tree.root,
        });
        assert_eq!(
            tree.validate(),
            Err(CodeTreeError::Cycle(tree.root)),
            "a valid role edge back to its owner must be diagnosed as a cycle"
        );
    });
}

#[test]
fn validation_rejects_noncurrent_code_schema() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"x";
        let mut tree = crate::test_fixtures::expression(UnitId(91), FileId(9), source);
        let noncurrent_schema_version = CodeSchemaVersion(CODE_SCHEMA_VERSION.0 + 1);
        tree.schema_version = noncurrent_schema_version;
        assert_eq!(
            tree.validate(),
            Err(CodeTreeError::SchemaMismatch {
                expected: CODE_SCHEMA_VERSION,
                actual: noncurrent_schema_version
            })
        );
    });
}

#[test]
fn capture_scope_retains_its_owner_independently_from_syntax_source() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"x";
        let mut tree = crate::test_fixtures::expression(UnitId(91), FileId(9), source);
        tree.capture_scope = Some(ScopeRef {
            source: jai_base::SourceOwnerIdentity::Instance(UnitId(91)),
            file: FileId(99),
            scope: 4,
        });
        tree.validate().unwrap();
        tree.capture_scope.as_mut().unwrap().source =
            jai_base::SourceOwnerIdentity::Instance(UnitId(92));
        tree.validate().unwrap();
        assert_eq!(
            tree.nodes[tree.root.0 as usize]
                .source
                .location()
                .unwrap()
                .owner,
            jai_base::SourceOwnerIdentity::Instance(UnitId(91))
        );
        assert_eq!(
            tree.capture_scope.unwrap().source,
            jai_base::SourceOwnerIdentity::Instance(UnitId(92))
        );
    });
}

#[test]
fn rejects_noncanonical_node_ids_and_out_of_range_child_spans() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"x";
        let mut tree = crate::test_fixtures::expression(UnitId(120), FileId(12), source);
        tree.nodes[0].id = CodeNodeId(9);
        assert!(matches!(
            tree.validate(),
            Err(CodeTreeError::InvalidNodeId { .. })
        ));

        let source = b"f(x)";
        let mut tree = crate::test_fixtures::expression(UnitId(130), FileId(13), source);
        tree.nodes[0].source.authored_mut().unwrap().range.end = 100;
        assert!(matches!(
            tree.validate(),
            Err(CodeTreeError::InvalidSourceRange { .. })
        ));
    });
}

#[test]
fn extract_subgraph_rejects_a_cycle() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"main :: () {}";
        let mut tree = crate::procedure_header_graph(
            UnitId(172),
            FileId(17),
            source,
            Some(b"/project/main.jai"),
        );
        let root = tree.root;
        tree.nodes[root.0 as usize]
            .child_edges
            .push(crate::CodeNodeChild {
                modifier: Default::default(),
                role: crate::CodeChildRole::BlockStatement(0),
                node: root,
            });
        assert!(matches!(
            tree.extract_subgraph(root),
            Err(CodeTreeError::Cycle(_))
        ));
    });
}

#[test]
fn subgraph_extraction_preserves_shared_identity_and_distinct_occurrence_slots() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1 + 2";
        let mut tree = crate::test_fixtures::expression(UnitId(174), FileId(17), source);
        let left = tree.nodes[tree.root.0 as usize]
            .child(crate::CodeChildRole::BinaryLeft)
            .unwrap();
        tree.set_child_edges(tree.root, vec![
            crate::CodeNodeChild {
                modifier: Default::default(),
                role: crate::CodeChildRole::BinaryLeft,
                node: left,
            },
            crate::CodeNodeChild {
                modifier: Default::default(),
                role: crate::CodeChildRole::BinaryRight,
                node: left,
            },
        ])
        .unwrap();
        let materialized = tree.extract_subgraph(tree.root).unwrap();
        let children = &materialized.nodes[materialized.root.0 as usize].child_edges;
        assert_eq!(children.len(), 2);
        assert_eq!(children[0].node, children[1].node);
        assert_eq!(materialized.nodes.len(), 2);
        assert_eq!(
            materialized.render_node(materialized.root).unwrap(),
            "1 + 1"
        );
        let render = |remaining_occurrences, byte_limit| {
            materialized.render_node_inner::<false>(materialized.root, &mut RenderAnchors {
                remaining_occurrences,
                byte_limit,
                origins: None,
                roles: None,
            })
        };
        assert_eq!(render(3, 5).unwrap(), b"1 + 1");
        assert_eq!(
            render(2, 5),
            Err(CodeTreeError::RenderLimit {
                variable: RENDER_OCCURRENCES.variable
            })
        );
        assert_eq!(
            render(3, 4),
            Err(CodeTreeError::RenderLimit {
                variable: RENDER_BYTES.variable
            })
        );
    });
}

#[test]
fn cross_source_graft_keeps_node_provenance_and_parent_occurrence_slots() {
    let source = b"1 + 2";
    let tree = expression_in_context(UnitId(180), FileId(18), source, CodeSyntaxContextId(2));
    let right = tree.nodes[tree.root.0 as usize]
        .child(CodeChildRole::BinaryRight)
        .unwrap();
    let mut foreign_source = vec![b' '; 128];
    foreign_source.push(b'7');
    let mut foreign = expression_in_context(
        UnitId(181),
        FileId(19),
        &foreign_source,
        CodeSyntaxContextId(3),
    );
    let scope = ScopeRef {
        source: jai_base::SourceOwnerIdentity::Instance(UnitId(181)),
        file: FileId(19),
        scope: 41,
    };
    foreign.capture_scope = Some(scope);
    let mut store = CodeTreeStore::new();
    let pin = store.publish(foreign).unwrap();
    let mut replacement = pin.nodes[pin.root.0 as usize].clone();
    replacement.id = right;
    replacement.source = pin.syntax_source(pin.root).unwrap();
    let grafted = tree.replace_node(right, replacement).unwrap();
    assert_eq!(grafted.render_node(grafted.root).unwrap(), "1 + 7");
    assert_eq!(grafted.source_location(right).unwrap().range.start, 128);
    let (lexical, original) = grafted.lexical_origin(right).unwrap();
    assert_eq!(lexical.capture_scope, Some(scope));
    assert_eq!(original, pin.root);
    assert_eq!(
        grafted.nodes[right.0 as usize].source.syntax_context(),
        Some(CodeSyntaxContextId(3))
    );
    let extracted = grafted.extract_subgraph(grafted.root).unwrap();
    assert_eq!(extracted.render_node(extracted.root).unwrap(), "1 + 7");
    drop(store);
    assert_eq!(grafted.source_backing(right).unwrap(), foreign_source);
}

#[test]
fn copied_nodes_keep_the_exact_source_through_edit_and_extraction() {
    let source = b"1 + 2";
    let tree = crate::test_fixtures::expression(UnitId(99324), FileId(99324), source);
    let left = tree.nodes[tree.root.0 as usize]
        .child(CodeChildRole::BinaryLeft)
        .unwrap();
    let right = tree.nodes[tree.root.0 as usize]
        .child(CodeChildRole::BinaryRight)
        .unwrap();
    let foreign_source = b"7";
    let foreign = expression_in_context(
        UnitId(99325),
        FileId(99325),
        foreign_source,
        CodeSyntaxContextId(1),
    );
    let mut store = CodeTreeStore::new();
    let source_pin = store.publish(foreign).unwrap();
    let replacement = |id| {
        let mut node = source_pin.node(source_pin.root).unwrap().clone();
        node.id = id;
        node.source = source_pin.syntax_source(source_pin.root).unwrap();
        node
    };
    let tree = tree.replace_node(left, replacement(left)).unwrap();
    let tree = tree.replace_node(right, replacement(right)).unwrap();
    let pin = store.publish(tree).unwrap();
    let mut journal = store.begin_journal(pin.version()).unwrap();
    journal
        .set_text(pin.tree().handle(left), Some("8".into()))
        .unwrap();
    let edited = journal.commit(&mut store).unwrap();
    let extracted = store
        .snapshot_from_node(CodeNodeHandle {
            version: edited,
            node: pin.root,
        })
        .unwrap();
    let extracted = store.published(extracted).unwrap();
    store
        .set_literal_s64(
            CodeNodeHandle {
                version: edited,
                node: right,
            },
            9,
        )
        .unwrap();
    let view_copy = store
        .snapshot_from_node(CodeNodeHandle {
            version: edited,
            node: pin.root,
        })
        .unwrap();
    let view_copy = store.published(view_copy).unwrap();
    assert_eq!(view_copy.render_node(view_copy.root).unwrap(), "8 + 9");
    for tree in [&extracted, &view_copy] {
        for role in [CodeChildRole::BinaryLeft, CodeChildRole::BinaryRight] {
            let node = tree.node(tree.root).unwrap().child(role).unwrap();
            let (source, original) = tree.node(node).unwrap().source.retained_source().unwrap();
            assert!(source.same_revision(&source_pin));
            assert_eq!(original, source_pin.root);
        }
    }
}

#[test]
fn fresh_unbound_syntax_needs_no_fabricated_source_or_context() {
    let mut node = CodeNode::unbound(CodeNodeId(0), CodeNodeKind::Literal);
    node.literal = Some(CodeLiteralValue::Number {
        text: "42".into(),
        kind: jai_parse::NumberKind::DecimalInteger,
        s64: Some(42),
    });
    let tree = CodeTree::from_syntax(CodeNodeId(0), vec![node]).unwrap();
    tree.validate().unwrap();
    assert_eq!(tree.render_node(tree.root).unwrap(), "42");
    assert!(tree.source_location(tree.root).is_none());
    assert!(tree.lexical_origin(tree.root).is_none());
    assert!(tree.nodes[0].source.syntax_context().is_none());
}

#[test]
fn preorder_retains_edge_order_and_postorder_deduplicates_shared_nodes() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1 + 2";
        let mut tree = crate::test_fixtures::expression(UnitId(175), FileId(17), source);
        let root = tree.root;
        let left = tree.nodes[root.0 as usize]
            .child(crate::CodeChildRole::BinaryLeft)
            .unwrap();
        let right = tree.nodes[root.0 as usize]
            .child(crate::CodeChildRole::BinaryRight)
            .unwrap();
        let source_order = tree
            .postorder()
            .unwrap()
            .into_iter()
            .map(|handle| handle.node)
            .collect::<Vec<_>>();
        assert_eq!(source_order, vec![left, right, root]);
        assert_eq!(
            tree.postorder_from(left)
                .unwrap()
                .into_iter()
                .map(|handle| handle.node)
                .collect::<Vec<_>>(),
            vec![left],
            "an interior observation must not select its sibling or parent"
        );
        tree.nodes[left.0 as usize].enclosing_load = Some(crate::CodeNodeReference::Local(root));
        assert_eq!(
            tree.postorder()
                .unwrap()
                .into_iter()
                .map(|handle| handle.node)
                .collect::<Vec<_>>(),
            vec![left, right, root],
            "non-owning back-links are not traversal edges"
        );
        tree.set_child_edges(root, vec![
            crate::CodeNodeChild {
                modifier: Default::default(),
                role: crate::CodeChildRole::BinaryLeft,
                node: left,
            },
            crate::CodeNodeChild {
                modifier: Default::default(),
                role: crate::CodeChildRole::BinaryRight,
                node: left,
            },
        ])
        .unwrap();
        let order = tree
            .preorder()
            .unwrap()
            .into_iter()
            .map(|handle| handle.node)
            .collect::<Vec<_>>();
        assert_eq!(order, vec![root, left, left]);
        let postorder = tree
            .postorder()
            .unwrap()
            .into_iter()
            .map(|handle| handle.node)
            .collect::<Vec<_>>();
        assert_eq!(postorder, vec![left, root]);
        // An editable graph can be given an edge back to its root, which a
        // traversal must refuse rather than follow forever.
        tree.set_child_edges(left, vec![crate::CodeNodeChild {
            modifier: Default::default(),
            role: crate::CodeChildRole::StructLiteralArgument(0),
            node: root,
        }])
        .unwrap();
        assert_eq!(tree.preorder(), Err(CodeTreeError::Cycle(root)));
        assert_eq!(tree.postorder(), Err(CodeTreeError::Cycle(root)));
    });
}

#[test]
fn comma_modifiers_survive_shared_syntax_extraction_and_journal_updates() {
    use crate::{
        CodeArgumentModifier as Modifier, CodeChildRole as Role, CodeNode, CodeNodeChild,
        CodeNodeId, CodeNodeKind,
    };
    let mut root = CodeNode::unbound(CodeNodeId(0), CodeNodeKind::Aggregate);
    let mut target = CodeNode::unbound(CodeNodeId(1), CodeNodeKind::Ident);
    target.text = Some("target".into());
    root.child_edges = vec![
        CodeNodeChild {
            role: Role::AggregateElement(0),
            node: target.id,
            modifier: Modifier::Declare,
        },
        CodeNodeChild {
            role: Role::AggregateElement(1),
            node: target.id,
            modifier: Modifier::Assign,
        },
    ];
    let tree = CodeTree::from_syntax(root.id, vec![root, target]).unwrap();
    tree.validate().unwrap();
    let extracted = tree.extract_subgraph(tree.root).unwrap();
    assert_eq!(extracted.nodes.len(), 2);
    let edges = &extracted.nodes[extracted.root.0 as usize].child_edges;
    assert_eq!(edges[0].node, edges[1].node);
    assert_eq!([edges[0].modifier, edges[1].modifier], [
        Modifier::Declare,
        Modifier::Assign
    ]);
    assert_eq!(
        extracted.render_node(extracted.root).unwrap(),
        "(target:, target=)"
    );

    let mut store = crate::CodeTreeStore::new();
    let pin = store.publish(extracted).unwrap();
    let handle = pin.handle(pin.root);
    let mut journal = store.begin_journal(pin.version()).unwrap();
    let mut edges = journal.child_edges(handle).unwrap();
    edges[0].modifier = Modifier::Assign;
    edges[1].modifier = Modifier::Declare;
    journal.set_child_edges(handle, &edges).unwrap();
    let next = journal.commit(&mut store).unwrap();
    assert_eq!(pin.render_node(pin.root).unwrap(), "(target:, target=)");
    let next = store.published(next).unwrap();
    assert_eq!(next.render_node(next.root).unwrap(), "(target=, target:)");

    let mut invalid = tree;
    invalid.nodes[0].kind = CodeNodeKind::Block;
    invalid.nodes[0].child_edges[0].role = Role::BlockMember(0);
    invalid.nodes[0].child_edges[1].role = Role::BlockMember(1);
    assert!(matches!(
        invalid.validate(),
        Err(CodeTreeError::InvalidArgumentModifier {
            parent: CodeNodeId(0),
            ..
        })
    ));
    assert_eq!(Modifier::try_from(3), Err(()));
}

#[test]
fn parsed_compound_declarations_preserve_targets_types_places_and_source_gaps() {
    use crate::CodeChildRole as Role;
    for source in [
        "first, second := 11, 13;",
        "first, second: s32 = 11, 13;",
        "first, second: s32, float = 11, 1.5;",
        "first: s32, second: float = 11, 1.5;",
        "first:, record.value = pair();",
    ] {
        let (parsed, tree) = project(
            UnitId(183),
            FileId(183),
            source.as_bytes(),
            b"/project/compound.jai",
        );
        let compound = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::CompoundDeclaration)
            .unwrap_or_else(|| panic!("{source}: no compound node"));
        let list = tree
            .node(compound.child(Role::CompoundAssignment).unwrap())
            .unwrap();
        let targets = list
            .child_edges
            .iter()
            .filter(|edge| matches!(edge.role, Role::AggregateElement(_)))
            .collect::<Vec<_>>();
        assert_eq!(targets.len(), 2, "{source}");
        let first = tree.node(targets[0].node).unwrap();
        let V::Declaration { form, declaration } =
            parsed.tree.node(syntax_node(&parsed, &tree, compound.id))
        else {
            panic!("compound declaration")
        };
        let mut places = parsed
            .tree
            .list(declaration.targets)
            .map(|id| parsed.tree.declaration_target(id, form).0);
        assert_eq!(Some(syntax_node(&parsed, &tree, first.id)), places.next());
        let properties = tree
            .node(compound.child(Role::CompoundProperties).unwrap())
            .unwrap();
        assert_eq!(properties.kind, CodeNodeKind::Declaration);
        assert!(
            tree.authored_occurrence(properties.id).is_none(),
            "{source}: shared properties do not select a binding"
        );
        assert!(
            properties.child(Role::DeclarationExpression).is_some(),
            "{source}"
        );
        if source == "first, second: s32, float = 11, 1.5;" {
            let ty = tree
                .node(properties.child(Role::DeclarationType).unwrap())
                .unwrap();
            let types = tree
                .node(ty.child(Role::TypeValuedExpression).unwrap())
                .unwrap();
            assert_eq!(types.kind, CodeNodeKind::Aggregate);
            assert_eq!(
                types.child_edges.len(),
                2,
                "neither target type is discarded"
            );
        }
        if source == "first: s32, second: float = 11, 1.5;" {
            assert!(properties.child(Role::DeclarationType).is_none());
            for target in &targets {
                let target = tree.node(target.node).unwrap();
                assert_eq!(target.kind, CodeNodeKind::Declaration);
                assert!(target.child(Role::DeclarationType).is_some());
            }
        }
        if source == "first:, record.value = pair();" {
            let place = tree.node(targets[1].node).unwrap();
            let reference = syntax_node(&parsed, &tree, place.id);
            assert_eq!(Some(reference), places.next());
            assert!(matches!(parsed.tree.node(reference), V::Member { .. }));
            assert_eq!(targets[0].modifier, crate::CodeArgumentModifier::Declare);
            assert_eq!(targets[1].modifier, crate::CodeArgumentModifier::Assign);
        }
        assert_eq!(tree.render_node(tree.root).unwrap(), source, "{source}");
        tree.validate().unwrap();
    }
}

#[test]
fn compound_declaration_owns_shared_properties_and_target_list_roles() {
    use crate::{CodeChildRole as Role, CodeNode, CodeNodeChild, CodeNodeId, CodeNodeKind as Kind};
    let mut root = CodeNode::unbound(CodeNodeId(0), Kind::CompoundDeclaration);
    let mut targets = CodeNode::unbound(CodeNodeId(1), Kind::Aggregate);
    let mut target = CodeNode::unbound(CodeNodeId(2), Kind::Ident);
    target.text = Some("item".into());
    let mut properties = CodeNode::unbound(CodeNodeId(3), Kind::Declaration);
    properties.text = Some(String::new());
    let number = |id, value: i64| {
        let mut node = CodeNode::unbound(CodeNodeId(id), Kind::Literal);
        node.literal = Some(crate::CodeLiteralValue::Number {
            text: value.to_string(),
            kind: jai_parse::NumberKind::DecimalInteger,
            s64: Some(value),
        });
        node
    };
    let mut note = CodeNode::unbound(CodeNodeId(6), Kind::Note);
    note.text = Some("@\"phase_one\"".into());
    let edge = |role, node| CodeNodeChild {
        role,
        node: CodeNodeId(node),
        modifier: Default::default(),
    };
    root.child_edges = vec![
        edge(Role::CompoundAssignment, 1),
        edge(Role::CompoundProperties, 3),
        edge(Role::DeclarationAlignment, 5),
        edge(Role::DeclarationNote(0), 6),
    ];
    targets.child_edges = vec![edge(Role::AggregateElement(0), 2)];
    properties.child_edges = vec![edge(Role::DeclarationExpression, 4)];
    let mut tree = CodeTree::from_syntax(root.id, vec![
        root,
        targets,
        target,
        properties,
        number(4, 53),
        number(5, 16),
        note,
    ])
    .unwrap();
    tree.validate().unwrap();
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "item := 53 #align 16 @\"phase_one\""
    );
    assert!(!tree.set_operator_type(tree.root, 0).unwrap());
    assert!(tree.set_operator_type(tree.root, b'=' as u32).unwrap());
    assert_eq!(
        tree.render_node(tree.root).unwrap(),
        "item = 53 #align 16 @\"phase_one\""
    );
    let copied = tree.extract_subgraph(tree.root).unwrap();
    copied.validate().unwrap();
    assert_eq!(
        copied.render_node(copied.root).unwrap(),
        tree.render_node(tree.root).unwrap()
    );
}

#[test]
fn postorder_handles_deep_owned_graphs_iteratively() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"0";
        let mut tree = crate::test_fixtures::expression(UnitId(177), FileId(17), source);
        let depth = 20_000u32;
        let root = tree.root;
        tree.nodes[root.0 as usize].kind = crate::CodeNodeKind::Extension { tag: "deep".into() };
        for index in 1..depth {
            let mut node = tree.nodes[root.0 as usize].clone();
            node.id = crate::CodeNodeId(index);
            node.child_edges = vec![crate::CodeNodeChild {
                modifier: Default::default(),
                role: crate::CodeChildRole::ExtensionOperand(0),
                node: crate::CodeNodeId(index - 1),
            }];
            tree.nodes.push(node);
        }
        tree.root = crate::CodeNodeId(depth - 1);

        let order = tree
            .postorder()
            .expect("deep owned graph")
            .into_iter()
            .map(|handle| handle.node)
            .collect::<Vec<_>>();
        assert_eq!(order.len(), depth as usize);
        assert_eq!(order.first(), Some(&root));
        assert_eq!(order.last(), Some(&tree.root));
    });
}

#[test]
fn dedicated_directive_nodes_keep_their_public_kinds() {
    for (directive, expected) in [
        (jai_parse::DirectiveKind::Run, "DIRECTIVE_RUN"),
        (jai_parse::DirectiveKind::Code, "DIRECTIVE_CODE"),
        (jai_parse::DirectiveKind::Insert, "DIRECTIVE_INSERT"),
        (jai_parse::DirectiveKind::Modify, "DIRECTIVE_MODIFY"),
        (jai_parse::DirectiveKind::Location, "DIRECTIVE_LOCATION"),
    ] {
        assert_eq!(
            crate::CodeNodeKind::Directive(directive).jai_code_node_kind_name(),
            expected
        );
    }
    assert_eq!(
        crate::CodeNodeKind::Directive(jai_parse::DirectiveKind::If).jai_code_node_kind_name(),
        "IF"
    );
}

#[test]
fn selected_call_arguments_remap_on_extraction_and_invalidate_on_edit() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"wrapper(target(\"%\", 7))";
        let mut tree = crate::test_fixtures::expression(UnitId(176), FileId(17), source);
        let inner_call = tree.nodes[tree.root.0 as usize]
            .child(crate::CodeChildRole::CallArgumentExpression(0))
            .unwrap();
        let arguments = tree.arguments(inner_call).unwrap();
        tree.nodes[inner_call.0 as usize].procedure_call = Some(crate::CodeProcedureCallMetadata {
            arguments_sorted: vec![
                Some(crate::CodeNodeReference::Local(arguments[0].expression)),
                None,
                Some(crate::CodeNodeReference::Local(arguments[1].expression)),
            ],
            num_return_values_received: 1,
            ..crate::CodeProcedureCallMetadata::default()
        });

        let mut extracted = tree.extract_subgraph(inner_call).unwrap();
        let call = extracted.root;
        let sorted = &extracted.nodes[call.0 as usize]
            .procedure_call
            .as_ref()
            .unwrap()
            .arguments_sorted;
        assert_eq!(sorted, &[
            Some(crate::CodeNodeReference::Local(
                extracted.nodes[call.0 as usize]
                    .child(crate::CodeChildRole::CallArgumentExpression(0))
                    .unwrap()
            )),
            None,
            Some(crate::CodeNodeReference::Local(
                extracted.nodes[call.0 as usize]
                    .child(crate::CodeChildRole::CallArgumentExpression(1))
                    .unwrap()
            )),
        ]);
        let value = extracted.nodes[call.0 as usize]
            .child(crate::CodeChildRole::CallArgumentExpression(1))
            .unwrap();
        extracted.set_text(value, Some("8".into())).unwrap();
        assert!(extracted.nodes[call.0 as usize].procedure_call.is_none());
    });
}

#[test]
fn validation_names_the_failing_structure() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"f(x = 1)", 176);
        tree.validate().unwrap();
        let call = tree.root;
        let mut mismatched = tree.clone();
        mismatched.nodes[call.0 as usize]
            .child_edges
            .iter_mut()
            .find(|edge| edge.role == crate::CodeChildRole::CallArgumentExpression(0))
            .unwrap()
            .role = crate::CodeChildRole::CallArgumentExpression(1);
        assert_eq!(
            mismatched.validate(),
            Err(CodeTreeError::InvalidArgumentRoles(call))
        );
        let mut orphaned = tree.clone();
        let orphan = orphaned.nodes[call.0 as usize]
            .child(crate::CodeChildRole::CallArgumentName(0))
            .unwrap();
        orphaned.nodes[call.0 as usize]
            .child_edges
            .retain(|edge| edge.role != crate::CodeChildRole::CallArgumentName(0));
        assert_eq!(
            orphaned.validate(),
            Err(CodeTreeError::UnreachableNode(orphan))
        );
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let other = CodeNodeId(call.0 + 1);
        assert_eq!(
            store
                .code(crate::CodeHandle {
                    version,
                    root: other
                })
                .err(),
            Some(CodeTreeError::RootMismatch {
                expected: call,
                actual: other
            })
        );
    });
}

#[test]
fn validation_rejects_gaps_in_block_member_and_statement_slots() {
    jai_base::run_on_compiler_stack(|| {
        let (_, mut members) = project(
            UnitId(177),
            FileId(17),
            b"first :: 1; second :: 2;",
            b"/project/block-member-gap.jai",
        );
        members.validate().unwrap();
        let block = members.root;
        let second = members.nodes[block.0 as usize]
            .child_edges
            .iter_mut()
            .find(|edge| edge.role == CodeChildRole::BlockMember(1))
            .unwrap();
        second.role = CodeChildRole::BlockMember(2);
        assert_eq!(
            members.validate(),
            Err(CodeTreeError::BlockChildIndexMismatch {
                parent: block,
                role: CodeChildRole::BlockMember(2),
                expected: 1,
                actual: 2,
            })
        );

        let source = b"#code { if true {} if false {} }";
        let mut tree =
            crate::test_fixtures::captured_code_in_scope(UnitId(177), FileId(17), source, 0);
        tree.validate().unwrap();
        let block = tree.root;
        let second = tree.nodes[block.0 as usize]
            .child_edges
            .iter_mut()
            .find(|edge| edge.role == crate::CodeChildRole::BlockStatement(1))
            .unwrap();
        second.role = crate::CodeChildRole::BlockStatement(2);
        assert_eq!(
            tree.validate(),
            Err(CodeTreeError::BlockChildIndexMismatch {
                parent: block,
                role: crate::CodeChildRole::BlockStatement(2),
                expected: 1,
                actual: 2,
            })
        );
    });
}

#[test]
fn code_tree_errors_display_specific_public_causes_without_internal_ids() {
    let node = CodeNodeId(0x5EED_C0DE);
    let child = CodeNodeId(0xF00D_BAAD);
    let version = CodeTreeVersion(0x5EED_C0DE_DEAD_BEEF);
    let unit = UnitId(0x5EED_C0DE);
    let owner = crate::CodeTreeOwnerId(0x5EED_C0DE_DEAD_BEEF);
    let code_source = crate::CodeSource {
        owner: jai_base::SourceOwnerIdentity::Instance(unit),
        file: FileId(0xF00D),
        range: jai_base::TextRange::new(0x5EED, 0xF00D),
        origin: None,
    };
    let extension = CodeNodeKind::Extension {
        tag: "private-extension-tag".into(),
    };
    let cases = [
        (
            CodeTreeError::NotLoopControl(node),
            "The Code node is not a loop transfer.",
        ),
        (
            CodeTreeError::MissingPresentationSource(node),
            "The Code occurrence has no valid source presentation backing.",
        ),
        (
            CodeTreeError::InvalidPresentationSlots(node),
            "The Code occurrence slots do not match their syntax roles or source backing.",
        ),
        (
            CodeTreeError::InvalidTypeConstraint(node),
            "The polymorphic type's binder or constraint does not match its syntax operands.",
        ),
        (
            CodeTreeError::InvalidArgumentModifier {
                parent: node,
                role: CodeChildRole::DeclarationType,
            },
            "Only a comma-separated argument occurrence can declare or assign its target.",
        ),
        (
            CodeTreeError::CompilerStack,
            "Code syntax exceeds the compiler stack budget.",
        ),
        (
            CodeTreeError::RenderLimit {
                variable: RENDER_BYTES.variable,
            },
            "Code rendering exceeds the JAI_CODE_RENDER_BYTES limit.",
        ),
        (CodeTreeError::Empty, "The Code syntax is empty."),
        (
            CodeTreeError::UnknownNode(node),
            "The referenced Code node does not exist.",
        ),
        (
            CodeTreeError::RootMismatch {
                expected: node,
                actual: child,
            },
            "The supplied Code node is not the root of this Code value.",
        ),
        (
            CodeTreeError::InvalidArgumentsNode(node),
            "Only a procedure call or return can supply arguments.",
        ),
        (
            CodeTreeError::InvalidArgumentRoles(node),
            "Argument names and values are not correctly paired or ordered.",
        ),
        (
            CodeTreeError::InvalidNodeId {
                expected: node,
                actual: child,
            },
            "A Code node is stored in the wrong graph position.",
        ),
        (
            CodeTreeError::InvalidChild {
                parent: node,
                child,
            },
            "A Code node refers to a child that does not exist.",
        ),
        (
            CodeTreeError::DuplicateChildRole {
                parent: node,
                role: CodeChildRole::DeclarationType,
            },
            "A Code node assigns the same child field more than once.",
        ),
        (
            CodeTreeError::IndexedChildRoleMismatch {
                parent: node,
                expected: CodeChildRole::UsingFilter(1),
                actual: CodeChildRole::UsingFilter(0),
            },
            "An indexed Code child list is missing or out of order.",
        ),
        (
            CodeTreeError::BlockChildIndexMismatch {
                parent: node,
                role: CodeChildRole::BlockMember(0),
                expected: 0,
                actual: 0x5EED,
            },
            "The block's member or statement list has missing or out-of-order entries.",
        ),
        (
            CodeTreeError::InvalidChildRole {
                parent: node,
                kind: extension,
                role: CodeChildRole::DeclarationType,
                location: Some(Box::new(code_source)),
            },
            "The UNINITIALIZED node contains a child in a field that this syntax does not support.",
        ),
        (
            CodeTreeError::InvalidChildRange {
                parent: node,
                child,
            },
            "A child lies outside its enclosing syntax.",
        ),
        (
            CodeTreeError::WrongNodeKind {
                node,
                expected: CodeNodeKind::ProcedureCall,
                actual: CodeNodeKind::Literal,
            },
            "Expected a PROCEDURE_CALL node, but received LITERAL.",
        ),
        (
            CodeTreeError::InvalidNamedNode(node),
            "The named Code node has no source identifier to edit.",
        ),
        (
            CodeTreeError::ForeignHandle {
                expected: version,
                actual: CodeTreeVersion(version.0 + 1),
            },
            "The Code node belongs to a different Code revision.",
        ),
        (
            CodeTreeError::InvalidLiteral(node),
            "The Code node is not a literal of the required form.",
        ),
        (
            CodeTreeError::MissingExtractIndex(node),
            "The EXTRACT node has no explicit signed index.",
        ),
        (
            CodeTreeError::MissingOperatorType(node),
            "The operator node has no operator selection.",
        ),
        (
            CodeTreeError::InvalidOperatorType {
                node,
                value: 0x5EED,
            },
            "The operator selection is not recognized.",
        ),
        (
            CodeTreeError::OperatorTypeOnNonOperator(node),
            "A non-operator node contains an operator selection.",
        ),
        (
            CodeTreeError::InvalidRunModifiers(node),
            "#run modifiers `host` and `stallable` are mutually exclusive.",
        ),
        (
            CodeTreeError::InvalidQueryKind(node),
            "The query kind is not recognized or is not supported as editable syntax.",
        ),
        (
            CodeTreeError::InvalidTypeDirective(node),
            "A Code type directive has inconsistent modifiers or target.",
        ),
        (
            CodeTreeError::MissingOperatorToken(node),
            "The operator's source spelling is missing.",
        ),
        (
            CodeTreeError::InvalidSourceRange {
                node,
                range: jai_base::TextRange::new(0x5EED, 0xF00D),
            },
            "The Code node's source range is invalid.",
        ),
        (
            CodeTreeError::InvalidProviderDeclarationAnchor {
                node,
                range: jai_base::TextRange::new(0x5EED, 0xF00D),
            },
            "A Code provider declaration anchor has an invalid range.",
        ),
        (
            CodeTreeError::SourceUnitMismatch {
                node,
                expected: jai_base::SourceOwnerIdentity::Instance(unit),
                actual: jai_base::SourceOwnerIdentity::Instance(UnitId(unit.0 + 1)),
            },
            "The Code node belongs to a different source owner.",
        ),
        (
            CodeTreeError::Cycle(node),
            "The Code syntax contains a cycle through owned children.",
        ),
        (
            CodeTreeError::UnreachableNode(node),
            "A Code node is not reachable from the root.",
        ),
        (
            CodeTreeError::DuplicateVersion(version),
            "The Code revision has already been published.",
        ),
        (
            CodeTreeError::ReservationCountMismatch {
                reserved: 0x5EED,
                drafts: 0xF00D,
            },
            "The Code publication batch contains 61453 drafts, but reserved 24301 revisions.",
        ),
        (
            CodeTreeError::ReservationVersionMismatch {
                expected: version,
                actual: CodeTreeVersion(version.0 + 1),
            },
            "A Code draft does not use its reserved revision.",
        ),
        (
            CodeTreeError::ReservationAllocatorMismatch { owner },
            "The Code publication reservation belongs to a different owner.",
        ),
        (
            CodeTreeError::JournalIssuerMismatch {
                expected: owner,
                actual: crate::CodeTreeOwnerId(owner.0 + 1),
            },
            "The Code edits belong to a different owner.",
        ),
        (
            CodeTreeError::VersionSpaceExhausted,
            "No further Code revisions can be allocated.",
        ),
        (
            CodeTreeError::SchemaMismatch {
                expected: CodeSchemaVersion(0x5EED),
                actual: CodeSchemaVersion(0xF00D),
            },
            "The Code syntax uses an incompatible schema.",
        ),
        (
            CodeTreeError::StaleHandle(version),
            "The Code revision is no longer available.",
        ),
        (
            CodeTreeError::IncompleteMacroIdentifierRoles {
                identifier_nodes: vec![node],
                recorded_nodes: vec![child],
            },
            "The macro's identifier bindings do not cover its syntax exactly.",
        ),
        (
            CodeTreeError::MacroIdentifierTextMismatch {
                node,
                expected: "line\nbreak".into(),
                actual: "raw\ttext".into(),
            },
            "Expected macro identifier \"line\\nbreak\", but received \"raw\\ttext\".",
        ),
        (
            CodeTreeError::InvalidMacroBinders {
                expected: vec![crate::MacroBinderId(0x5EED)],
                recorded: vec![crate::MacroBinderId(0xF00D)],
            },
            "The macro's declaration binding list is inconsistent.",
        ),
        (
            CodeTreeError::InvalidMacroBinderReference {
                node,
                binder: crate::MacroBinderId(0x5EED),
            },
            "A macro identifier refers to a declaration binding that does not exist.",
        ),
    ];

    let variants = cases
        .iter()
        .map(|(error, _)| std::mem::discriminant(error))
        .collect::<jai_base::HashSet<_>>();
    assert_eq!(variants.len(), std::mem::variant_count::<CodeTreeError>());
    for (error, expected) in cases {
        assert_eq!(error.to_string(), expected);
    }
}

#[test]
fn deep_owned_chain_validates_extracts_and_visits_on_a_small_stack() {
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(|| {
            const COUNT: u32 = 4096;
            let nodes = (0..COUNT)
                .map(|id| {
                    let mut node = crate::CodeNode::unbound(CodeNodeId(id), CodeNodeKind::Block);
                    if id + 1 < COUNT {
                        node.child_edges.push(crate::CodeNodeChild {
                            role: CodeChildRole::BlockStatement(0),
                            node: CodeNodeId(id + 1),
                            modifier: Default::default(),
                        });
                    }
                    node
                })
                .collect();
            let tree = CodeTree::from_syntax(CodeNodeId(0), nodes).unwrap();
            tree.validate().unwrap();
            let extracted = tree.extract_subgraph(tree.root).unwrap();
            assert_eq!(extracted.nodes.len(), COUNT as usize);
            assert_eq!(
                extracted.preorder().unwrap().last().unwrap().node,
                CodeNodeId(COUNT - 1)
            );
            assert_eq!(
                extracted.postorder().unwrap().last().unwrap().node,
                extracted.root
            );
            let mut cycle = extracted;
            cycle.nodes[COUNT as usize - 1]
                .child_edges
                .push(crate::CodeNodeChild {
                    role: CodeChildRole::BlockStatement(0),
                    node: cycle.root,
                    modifier: Default::default(),
                });
            assert_eq!(cycle.validate(), Err(CodeTreeError::Cycle(cycle.root)));
            assert_eq!(
                cycle.extract_subgraph(cycle.root),
                Err(CodeTreeError::Cycle(cycle.root))
            );
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn argument_names_and_source_slots_follow_roles_after_reordering() {
    jai_base::run_on_compiler_stack(|| {
        let mut tree = stamped_expression_tree(b"f(1, x = 2, y = 3)", 176);
        let root = tree.root;
        let arguments = tree.arguments(root).unwrap();
        assert_eq!(arguments.len(), 3);
        assert!(arguments[0].name.is_none());
        assert_eq!(tree.node_text(arguments[1].name.unwrap()).unwrap(), "x");
        assert_eq!(tree.node_text(arguments[2].name.unwrap()).unwrap(), "y");
        let mut edges = tree.node(root).unwrap().child_edges.clone();
        edges.reverse();
        tree.set_child_edges(root, edges).unwrap();
        tree.validate().unwrap();
        assert_eq!(tree.arguments(root).unwrap(), arguments);
        assert_eq!(
            tree.render_node_with_origins(root).unwrap().0,
            "f(1, x = 2, y = 3)"
        );
        let crate::CodePresentation::SourceSlots(slots) =
            &mut tree.nodes[root.0 as usize].presentation
        else {
            panic!("reordering discarded the original slots");
        };
        slots[0].role = CodeChildRole::CallArgumentName(u32::MAX);
        assert_eq!(
            tree.validate(),
            Err(CodeTreeError::InvalidPresentationSlots(root))
        );
    });
}
