//! Source-backed lowering regression tests, independent of the legacy parser.

use jai_base::FileId;
use jai_core::SymId;
use jai_ir::{
    DeclKind, DecodedLiteral, DirectiveKind, ExprView, Fragment, FragmentRoot, Initializer, IrFile,
    StmtView,
};

fn parse_stock(label: &str, source: &[u8]) -> IrFile {
    let file = IrFile::parse(FileId(40), source.into());
    let errors: Vec<_> = file.diagnostics().collect();
    assert!(errors.is_empty(), "{label}: {errors:?}");
    file
}

fn startup_call(fragment: &Fragment) -> bool {
    fragment.stmt_ids().any(|id| {
        let StmtView::PushContext { value: Some(value), body: Some(body), defer_pop: false, .. } = fragment.stmt(id) else { return false; };
        if !matches!(fragment.expr(value), ExprView::Ident { symbol, .. } if symbol.as_str() == "first_thread_context") { return false; }
        let StmtView::Block { statements } = fragment.stmt(body) else { return false; };
        fragment.list(statements).any(|stmt| match fragment.stmt(stmt) {
            StmtView::Expr { values } => fragment.list(values).any(|expr| {
                let ExprView::Binary { op: jai_ir::Operator::Assign, rhs: expr, .. } = fragment.expr(expr) else { return false; };
                matches!(fragment.expr(expr), ExprView::Call { callee, .. } if matches!(fragment.expr(callee), ExprView::Ident { symbol, .. } if symbol.as_str() == "__program_main"))
            }),
            _ => false,
        })
    })
}

#[test]
fn stock_module_procedure_headers_and_body_anchors() {
    let stock: [(&str, &[u8]); 6] = [
        (
            "Preload",
            include_bytes!("../../../modules/Preload/module.jai"),
        ),
        (
            "Runtime_Support",
            include_bytes!("../../../modules/Runtime_Support/module.jai"),
        ),
        (
            "Runtime_Support_Crash_Handler",
            include_bytes!("../../../modules/Runtime_Support_Crash_Handler/module.jai"),
        ),
        ("Basic", include_bytes!("../../../modules/Basic/module.jai")),
        (
            "Temporary_Storage",
            include_bytes!("../../../modules/Basic/Temporary_Storage.jai"),
        ),
        ("POSIX", include_bytes!("../../../modules/POSIX/module.jai")),
    ];
    for (label, source) in stock {
        let file = parse_stock(label, source);
        assert!(file.outline().declarations().len() > 0, "{label}");
        for (id, row) in file.outline().declarations() {
            let head = file
                .lower_declaration(id)
                .unwrap_or_else(|| panic!("{label}: {}", row.name));
            if row.kind != DeclKind::Proc {
                continue;
            }
            let FragmentRoot::Declaration(decl) = head.root() else {
                panic!("{label}: {}", row.name)
            };
            let Initializer::Procedure(proc) = head.declaration(decl).initializer else {
                panic!("{label}: {}", row.name)
            };
            match &head.procedure(proc).body {
                jai_ir::ProcedureBody::Absent => (),
                jai_ir::ProcedureBody::Invalid(_) => {
                    panic!("{label}: invalid body anchor for {}", row.name)
                },
                continuation => {
                    let body = file
                        .lower_procedure_continuation(continuation)
                        .unwrap_or_else(|| panic!("{label}: {}", row.name));
                    assert!(matches!(
                        body.root(),
                        FragmentRoot::Statement(_) | FragmentRoot::Expression(_)
                    ));
                    assert!(!body.span().is_empty());
                },
            }
        }
        if label == "Runtime_Support" {
            assert!(
                file.outline()
                    .lookup(SymId::intern("__system_entry_point"))
                    .iter()
                    .filter_map(|&id| file.lower_procedure_body(id))
                    .any(|body| startup_call(&body))
            );
        }
    }
}

#[test]
fn crash_handler_compile_time_guard_and_stack_size_keep_their_operands() {
    let new = parse_stock(
        "Runtime_Support_Crash_Handler",
        include_bytes!("../../../modules/Runtime_Support_Crash_Handler/module.jai"),
    );
    let init = SymId::intern("init");
    let size = SymId::intern("ALTERNATE_STACK_SIZE");
    let body = new
        .lower_procedure_body(new.outline().lookup(init)[0])
        .unwrap();
    assert!(
        body.stmt_ids().any(|id| {
            let StmtView::If(node) = body.stmt(id) else { return false; };
            let Some((condition, yes)) = node.condition.zip(node.yes) else { return false; };
            node.phase == jai_ir::EvalPhase::Runtime
                && matches!(body.expr(condition), ExprView::Directive { directive } if body.directive(directive).kind == DirectiveKind::CompileTime)
                && matches!(body.stmt(yes), StmtView::Return { values, .. } if values.is_empty())
        }),
        "direct lowering lost the inline #compile_time guard:\n{}",
        jai_ir::dump_fragment(&body)
    );
    let fragment = new
        .lower_declaration(new.outline().lookup(size)[0])
        .unwrap();
    let FragmentRoot::Declaration(decl) = fragment.root() else {
        panic!("stack size declaration");
    };
    let Initializer::Values(values) = fragment.declaration(decl).initializer else {
        panic!("stack size initializer");
    };
    assert!(matches!(
        fragment.expr(fragment.list(values).next().unwrap()),
        ExprView::Literal { .. }
    ));
}

#[test]
fn direct_operator_binding_ignores_trivia_and_retains_operator_identity() {
    let source =
        b"operator /* comment */ - :: () {}; operator [ ]= :: () {}; operator *[ ] :: () {};";
    let new = IrFile::parse(FileId(42), source.as_slice().into());
    assert!(new.diagnostics().next().is_none());
    let names = new
        .outline()
        .declarations()
        .map(|(_, row)| row.name)
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        ["operator-", "operator[]=", "operator*[]"].map(SymId::intern)
    );
}

#[test]
fn authored_startup_and_foreign_operands_keep_their_roles() {
    let new = parse_stock(
        "authored",
        br#"
        #module_parameters(ENABLED := true);
        libc :: #system_library "libc";
        say :: (message: *u8) -> s32 #c_call #foreign libc "puts";
        Callback :: #type (count: s32) -> s32;
        #assert size_of(s32) == 4 "bad layout";
        #if ENABLED {
            #load "other.jai";
        }
        #program_export "main" #runtime_support start :: () #c_call {
            push_context first_thread_context { status = __program_main(); }
            push_context,defer_pop first_thread_context;
            push_context,defer_pop;
            mode := 2;
            if mode == { case 1; mode = 3; case 2; mode = 4; case; mode = 0; }
            values := float64.[0.1, -5.551115123125783e-18];
        }
    "#,
    );
    let name = SymId::intern("start");
    let body = new
        .lower_procedure_body(new.outline().lookup(name)[0])
        .unwrap();
    assert!(startup_call(&body));
    let patterns: Vec<_> = body
        .stmt_ids()
        .filter_map(|id| match body.stmt(id) {
            StmtView::Case { values, .. } => Some(body.list(values).len()),
            _ => None,
        })
        .collect();
    assert_eq!(patterns, [1, 1, 0]);
    assert!(body.expr_ids().any(|id| matches!(body.expr(id), ExprView::Aggregate { ty: Some(_), is_array: true, fields } if body.list(fields).len() == 2)));
    let say = SymId::intern("say");
    let decl = new.lower_declaration(new.outline().lookup(say)[0]).unwrap();
    let FragmentRoot::Declaration(root) = decl.root() else {
        panic!("expected a declaration");
    };
    let Initializer::Procedure(proc) = decl.declaration(root).initializer else {
        panic!("expected a procedure");
    };
    let foreign = decl
        .foreign_procedure(decl.procedure(proc))
        .unwrap()
        .unwrap();
    assert!(
        matches!(decl.expr(foreign.library.unwrap()), ExprView::Ident { symbol, .. } if symbol.as_str() == "libc")
    );
    assert_eq!(foreign.symbol.as_deref(), Some("puts"));
}

#[test]
fn duplicate_linkage_points_at_the_second_directive() {
    for source in [
        "f :: () #elsewhere A #foreign B;",
        "f: s32 #elsewhere A #elsewhere B;",
    ] {
        let file = parse_stock("duplicate linkage", source.as_bytes());
        let decl = file
            .lower_declaration(file.outline().lookup(SymId::intern("f"))[0])
            .unwrap();
        let FragmentRoot::Declaration(root) = decl.root() else {
            panic!("expected declaration")
        };
        let error = match decl.declaration(root).initializer {
            Initializer::Procedure(proc) => decl.foreign_procedure(decl.procedure(proc)),
            _ => decl.external_global(),
        }
        .unwrap_err();
        assert_eq!(error.span.start as usize, source.rfind('#').unwrap());
    }
}

#[test]
fn nested_continuations_and_string_segments_survive_dropping_the_outer_replay() {
    let file = IrFile::parse(
        FileId(41),
        (&br#"
        outer :: () {
            nested :: () -> string { return "first: " "\x41"; }
        }
    "#[..])
            .into(),
    );
    let outer = file
        .lower_procedure_body(file.outline().lookup(SymId::intern("outer"))[0])
        .unwrap();
    let (anchor, body) = outer
        .stmt_ids()
        .find_map(|id| {
            let StmtView::Decl { decl } = outer.stmt(id) else {
                return None;
            };
            let decl = outer.declaration(decl);
            let Initializer::Procedure(proc) = decl.initializer else {
                return None;
            };
            Some((decl.syntax, outer.procedure(proc).body.clone()))
        })
        .unwrap();
    drop(outer);
    let nested = file.lower_procedure_continuation(&body).unwrap();
    let bytes = nested
        .expr_ids()
        .find_map(|id| match nested.expr(id) {
            ExprView::Literal {
                token,
                kind: kind @ jai_ir::LiteralKind::String,
            } => match nested.decode_literal(token, kind).unwrap() {
                DecodedLiteral::Bytes(bytes) => Some(bytes),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    assert_eq!(bytes, b"first: A");
    assert!(file.lower_declaration_at(anchor).is_some());
}

#[test]
fn body_replay_projects_local_imports_without_entering_the_file_outline() {
    let file = parse_stock(
        "local import",
        br#"
        main :: () { Local :: #import "Sub\x6dodule"()(K = 7); }
    "#,
    );
    assert!(file.module_directives().next().is_none());
    let body = file
        .lower_procedure_body(file.outline().lookup(SymId::MAIN)[0])
        .unwrap();
    let site = body
        .expr_ids()
        .find_map(|id| {
            let ExprView::Directive { directive } = body.expr(id) else {
                return None;
            };
            match &body.directive(directive).payload {
                jai_ir::DirectivePayload::Module(site) => Some(site),
                _ => None,
            }
        })
        .expect("replayed import carries its syntax projection");
    assert_eq!(site.kind, jai_ir::ModuleDirectiveKind::Import);
    assert_eq!(site.path().unwrap().value, "Submodule");
    assert_eq!(body.syntax_span(site.owner), Some(site.range));
    assert_eq!(site.argument_groups.len(), 2);
    assert!(site.argument_groups[0].arguments.is_empty());
    assert_eq!(
        site.argument_groups[1].arguments[0].name,
        Some(SymId::intern("K"))
    );
}

#[test]
fn qualified_type_paths_preserve_module_names_and_computed_projections() {
    use jai_ir::{DeclTarget, TypeExprView};

    let file = parse_stock(
        "qualified types",
        b"control: POSIX.pthread_once_t; deep: Outer.Inner.Leaf; projected: Family(s32).Inner.Leaf;",
    );
    let lower_type = |name| {
        let fragment = file
            .lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap();
        let FragmentRoot::Declaration(decl) = fragment.root() else {
            panic!("declaration")
        };
        let [DeclTarget::Bind { ty: Some(ty), .. }] = fragment.declaration(decl).targets.as_ref()
        else {
            panic!("typed declaration")
        };
        let ty = *ty;
        (fragment, ty)
    };
    for (name, expected) in [
        ("control", &["POSIX", "pthread_once_t"][..]),
        ("deep", &["Outer", "Inner", "Leaf"][..]),
    ] {
        let (fragment, ty) = lower_type(name);
        let TypeExprView::Named { path } = fragment.ty(ty) else {
            panic!("expected one lexical path")
        };
        assert_eq!(
            fragment.list(path).map(SymId::as_str).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(fragment.type_ids().len(), 1);
    }
    let (fragment, ty) = lower_type("projected");
    let TypeExprView::Member { base, member } = fragment.ty(ty) else {
        panic!("outer type projection")
    };
    assert_eq!(member.as_str(), "Leaf");
    let TypeExprView::Member { base, member } = fragment.ty(base) else {
        panic!("inner type projection")
    };
    assert_eq!(member.as_str(), "Inner");
    assert!(matches!(fragment.ty(base), TypeExprView::Application(_)));
}
