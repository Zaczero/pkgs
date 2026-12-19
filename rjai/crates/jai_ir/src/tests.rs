//! Public paths exercising outline gating, demanded headers/bodies and local IR.

use std::sync::Arc;

use jai_base::FileId;
use jai_core::SymId;

use super::*;

fn parse(source: &[u8]) -> IrFile {
    IrFile::parse(FileId(12), Arc::from(source))
}

fn only(file: &IrFile, name: &str) -> LocalDeclId {
    let &[id] = file.outline().lookup(SymId::intern(name)) else {
        panic!("expected one declaration: {name}\n{}", dump_outline(file))
    };
    id
}

#[test]
fn inline_module_operands_preserve_bytes_and_reject_load_before_path_projection() {
    let file = parse(
        br#"
#import,string "// \xFF";
Here :: #import,string #string END
value :: 42;
END;
#load,string "decoy.jai";
#load "ordinary.jai";
"#,
    );
    let mut sites = file.module_directives();
    let quoted = sites.next().unwrap();
    assert!(
        matches!(quoted.operand.as_ref(), Ok(Some(ModuleDirectiveOperand::Inline { bytes, .. })) if bytes.as_ref() == b"// \xFF")
    );
    assert!(quoted.path().is_none());
    let here = sites.next().unwrap();
    assert!(
        matches!(here.operand.as_ref(), Ok(Some(ModuleDirectiveOperand::Inline { bytes, .. })) if bytes.starts_with(b"value :: 42;"))
    );
    let bad_load = sites.next().unwrap();
    assert!(bad_load.path().is_none());
    assert_eq!(bad_load.operand.as_ref().unwrap_err().code, "UNSUPPORTED");
    let ordinary_load = sites.next().unwrap().path().unwrap();
    assert_eq!(ordinary_load.kind, ModulePathKind::File);
    assert_eq!(ordinary_load.value, "ordinary.jai");
}

#[test]
fn module_operands_distinguish_omission_empty_paths_and_rejection() {
    let file = parse(
        br#"
#import,dir;
#import,dir "";
#import "";
#import Missing_Quotes;
"#,
    );
    let mut sites = file.module_directives();
    let omitted = sites.next().unwrap();
    assert!(matches!(omitted.operand.as_ref(), Ok(None)));
    assert!(omitted.path().is_none());
    let directory = sites.next().unwrap().path().unwrap();
    assert_eq!(directory.kind, ModulePathKind::Directory);
    assert!(directory.value.is_empty());
    let named = sites.next().unwrap().path().unwrap();
    assert_eq!(named.kind, ModulePathKind::Named);
    assert!(named.value.is_empty());
    let unquoted = sites.next().unwrap();
    assert!(unquoted.path().is_none());
    let diagnostic = unquoted.operand.as_ref().unwrap_err();
    assert_eq!(diagnostic.code, "EXPECTED");
    assert_eq!(diagnostic.notes.len(), 1);
}

#[test]
fn only_non_null_code_has_replayable_syntax() {
    let file = parse(b"main :: () { a :: #code /*,*/ (x + 5); b :: #code,null; }");
    let body = file.lower_procedure_body(only(&file, "main")).unwrap();
    let mut quotes = body.expr_ids().filter_map(|id| match body.expr(id) {
        ExprView::Quoted { syntax } => Some((id, syntax)),
        _ => None,
    });
    let (quote, syntax) = quotes.next().expect("bare expression quote");
    assert!(matches!(body.quoted(syntax), QuoteSyntax::Expression(_)));
    assert_eq!(body.text(body.expr_span(quote)), b"#code /*,*/ (x + 5)");
    let (_, empty) = quotes.next().expect("explicit null Code");
    assert_eq!(body.quoted(empty), QuoteSyntax::Null);
    assert!(body.lower_quote(empty).is_none());
    assert!(quotes.next().is_none());
    let payload = body
        .lower_quote(syntax)
        .expect("authored expression replay");
    assert_eq!(payload.text(payload.span()), b"(x + 5)");
    assert!(matches!(payload.root(), FragmentRoot::Expression(id)
        if matches!(payload.expr(id), ExprView::Binary { op: Operator::Plus, .. })));
}

#[test]
fn outline_preserves_visibility_and_guards_without_lowering_bodies() {
    let source = br#"
        #import "Basic";
        #module_parameters(N := 4);
        #scope_module
        run_me :: () { #run hidden_in_body(); }
        #scope_export
        Entry :: () #expand { `defer log(); }
        #if true {
            #load "selected.jai";
            #add_context sample: int;
            #assert true;
            Count :: 42;
        } else {
            #load "not_opened_by_ir.jai";
            Count :: 23;
        }
    "#;
    let file = parse(source);
    assert_eq!(file.fragments().len(), 1);
    assert_eq!(file.fragments().root().stmt_ids().len(), 0);
    assert_eq!(file.fragments().root().expr_ids().len(), 0);
    assert_eq!(
        file.outline()
            .declaration(only(&file, "run_me"))
            .unwrap()
            .visibility,
        ScopeVisibility::Module
    );
    assert_eq!(
        file.outline()
            .declaration(only(&file, "Entry"))
            .unwrap()
            .visibility,
        ScopeVisibility::Export
    );
    let counts = file.outline().lookup(SymId::intern("Count"));
    assert_eq!(counts.len(), 2);
    for (id, when) in counts
        .iter()
        .zip([ConditionalBranch::Then, ConditionalBranch::Else])
    {
        let branch = file.outline().declaration(*id).unwrap().branch.unwrap();
        assert_eq!(file.outline().branch(branch).unwrap().when, when);
    }
    let roots = file.outline().roots();
    assert!(roots.iter().all(|root| root.kind.run_use().is_none()));
    assert_eq!(
        roots
            .iter()
            .filter(|root| root.kind == MandatoryKind::Load && root.branch.is_some())
            .count(),
        2
    );
    assert!(
        roots
            .iter()
            .any(|root| root.kind == MandatoryKind::ContextContribution)
    );
    assert!(
        roots
            .iter()
            .any(|root| root.kind == MandatoryKind::ModuleParameters)
    );
    let condition = roots
        .iter()
        .find(|root| root.kind == MandatoryKind::CompileConditional)
        .unwrap();
    let fragment = file.lower_mandatory(*condition).unwrap();
    assert!(
        matches!(fragment.root(), FragmentRoot::Expression(id) if matches!(fragment.expr(id), ExprView::Literal { kind: LiteralKind::Bool(true), .. }))
    );
    assert_eq!(dump_outline(&file), dump_outline(&parse(source)));
}

#[test]
fn file_cases_lower_only_the_selector_labels_and_fallthrough() {
    let file = parse(
        br#"
        #if n == {
            case 1;
            case 2: Count :: expensive();
            #through;
            case; #load "other.jai";
        }
    "#,
    );
    let outline = file.outline();
    let branch = outline
        .declaration(only(&file, "Count"))
        .unwrap()
        .branch
        .unwrap();
    assert_eq!(
        outline.branch(branch).unwrap().when,
        ConditionalBranch::Case(1)
    );
    let load = file.module_directives().next().unwrap();
    assert_eq!(
        load.conditional_branches[0].branch,
        ConditionalBranch::Case(2)
    );
    let guard = file.lower_mandatory(outline.roots()[0]).unwrap();
    assert_eq!(
        guard
            .expr_ids()
            .map(|id| guard.text(guard.expr_span(id)))
            .collect::<Vec<_>>(),
        [b"n", b"1", b"2"]
    );
    assert!(guard.stmt_ids().all(|id| match guard.stmt(id) {
        StmtView::Case { body: None, .. } | StmtView::Block { .. } | StmtView::If(_) => true,
        StmtView::Directive { directive } =>
            guard.directive(directive).kind == DirectiveKind::Through,
        _ => false,
    }));
}

#[test]
fn demand_basic_procedure_and_lower_typed_control_and_calls() {
    let file = parse(
        br#"
        #no_context helper :: (value: $T, $$factor: int) -> T #expand {
            `defer cleanup();
            return value;
        }
        main :: () {
            using example;
            for <* value, index: numbers {
                defer cleanup();
                consume(value = value, ..numbers,, temp);
            }
            x := value.(u8, no_check);
            return;
        }
    "#,
    );
    let helper = only(&file, "helper");
    let header = file.lower_declaration(helper).unwrap();
    let FragmentRoot::Declaration(decl) = header.root() else {
        panic!("header")
    };
    let Initializer::Procedure(proc) = header.declaration(decl).initializer else {
        panic!("procedure")
    };
    let proc = header.procedure(proc);
    assert!(matches!(proc.body, ProcedureBody::Braced(_)));
    assert!(
        proc.modifiers
            .iter()
            .any(|m| m.kind == DirectiveKind::NoContext)
    );
    assert!(
        proc.modifiers
            .iter()
            .any(|m| m.kind == DirectiveKind::Expand)
    );
    assert!(header.stmt_ids().next().is_none());
    let expanded = file.lower_procedure_body(helper).unwrap();
    assert!(
        expanded
            .stmt_ids()
            .any(|id| matches!(expanded.stmt(id), StmtView::Defer { backticks: 1, .. }))
    );
    let body = file.lower_procedure_body(only(&file, "main")).unwrap();
    assert!(
        body.stmt_ids()
            .any(|id| matches!(body.stmt(id), StmtView::Using { .. }))
    );
    let loop_node = body
        .stmt_ids()
        .find_map(|id| match body.stmt(id) {
            StmtView::For(node) => Some(node),
            _ => None,
        })
        .unwrap();
    assert!(
        loop_node
            .flags
            .contains(ForFlags::REVERSE | ForFlags::POINTER)
    );
    assert_eq!(loop_node.value.unwrap().symbol.as_str(), "value");
    assert_eq!(loop_node.index.unwrap().symbol.as_str(), "index");
    let call = body.expr_ids().find_map(|id| match body.expr(id) {
        ExprView::Call { callee, args, .. } if matches!(body.expr(callee), ExprView::Ident { symbol, .. } if symbol.as_str() == "consume") => Some(args),
        _ => None,
    }).expect("consume call");
    let args: Vec<_> = body.list(call).collect();
    assert_eq!(args[0].name, Some(SymId::intern("value")));
    assert!(args[1].spread);
    assert!(args[2].after_context_separator && args[2].name.is_none());
    assert!(
        body.expr_ids()
            .any(|id| matches!(body.expr(id), ExprView::Cast {
                mode: CastMode::Unchecked,
                ty: Some(_),
                ..
            }))
    );
    assert_eq!(
        dump_fragment(&body),
        dump_fragment(&file.lower_procedure_body(only(&file, "main")).unwrap())
    );
}

#[test]
fn aggregate_continuations_keep_members_notes_and_layout_syntax() {
    let file = parse(
        br#"
        Flags :: enum_flags u8 { ENABLED; OTHER :: 8; }
        Node :: struct { payload: void @There; #place payload; }
        Payload :: union kind: Flags { .ENABLED,, first: u8; }
    "#,
    );
    for name in ["Flags", "Node", "Payload"] {
        let header = file.lower_declaration(only(&file, name)).unwrap();
        let FragmentRoot::Declaration(decl) = header.root() else {
            panic!("expected declaration")
        };
        let Initializer::Aggregate(id) = header.declaration(decl).initializer else {
            panic!("expected aggregate")
        };
        let aggregate = header.aggregate(id);
        assert_eq!(header.stmt_ids().len(), 0);
        let body = header.lower_aggregate_body(id).unwrap();
        assert!(
            body.stmt_ids()
                .any(|id| matches!(body.stmt(id), StmtView::Decl { .. })),
            "{}",
            dump_fragment(&body)
        );
        if name == "Payload" {
            assert_eq!(aggregate.tag.unwrap().name.symbol.as_str(), "kind");
        }
        if name == "Node" {
            assert!(dump_fragment(&body).contains("Place"));
        }
    }
}

#[test]
fn code_of_retains_grafts_in_defaults_and_regrouped_results() {
    let names = |fragment: &Fragment| {
        let mut ids: Vec<_> = fragment
            .expr_ids()
            .filter(|&id| {
                matches!(fragment.expr(id), ExprView::Ident { .. })
                    && fragment.text(fragment.expr_span(id)) == b"value"
            })
            .collect();
        ids.sort_unstable_by_key(|&id| fragment.expr_span(id).start);
        let [left, right, extent] = ids[..] else {
            panic!("expected three names")
        };
        [left, right, extent].map(LocalNode::Expression)
    };
    let donor = jai_intern::SyntaxContextId::from_u32(7);
    for prefix in ["", "#no_context "] {
        let text = format!("{prefix}f :: (n: int = value + value) -> [value]int {{}}");
        let file = parse(text.as_bytes());
        let header = file.lower_declaration(only(&file, "f")).unwrap();
        let FragmentRoot::Declaration(id) = header.root() else {
            panic!("expected binding")
        };
        let [_, right, extent] = names(&header);
        let overrides =
            NodeCtxOverrides::new(vec![(right, donor), (extent, ROOT_SYNTAX_CONTEXT)]).unwrap();
        let header = header.with_node_contexts(overrides);
        let body = header.lower_definition(id).unwrap();
        assert_eq!(body.file(), header.file());
        assert_eq!(body.source().as_ptr(), header.source().as_ptr());
        assert_eq!(names(&body).map(|name| body.node_context_override(name)), [
            None,
            Some(donor),
            Some(ROOT_SYNTAX_CONTEXT)
        ]);
    }
}

#[test]
fn publication_and_hygiene_do_not_replace_authored_fragments() {
    let mut file = parse(b"main :: () { return; }");
    let mut hygiene = SyntaxContextTable::new();
    let site = NodeRef {
        fragment: FragmentId::ROOT,
        index: 0,
    };
    let main = only(&file, "main");
    let context = hygiene.append(SyntaxContextKind::Expand {
        caller_ctx: ROOT_SYNTAX_CONTEXT,
        caller_scope: ScopeId::from_u32(0),
        def_ctx: ROOT_SYNTAX_CONTEXT,
        def_scope: ScopeId::from_u32(1),
        expand_local_scope: ScopeId::from_u32(2),
        call_site: site,
    });
    let fragment = file.lower_procedure_body(main).unwrap();
    let first = fragment.stmt_ids().next().unwrap();
    let overrides =
        NodeCtxOverrides::new(vec![(LocalNode::Statement(first), ROOT_SYNTAX_CONTEXT)]).unwrap();
    let id = file.fragments_mut().append(
        fragment
            .instantiated(FragmentOrigin::Expand { call_site: site }, context)
            .with_node_contexts(overrides),
    );
    let fragment = file.fragments().get(id).unwrap();
    assert_eq!(fragment.context(), context);
    assert_eq!(
        fragment.node_context(LocalNode::Statement(first)),
        ROOT_SYNTAX_CONTEXT
    );
    assert!(
        matches!(hygiene.get(context), Some(SyntaxContextKind::Expand { call_site, .. }) if *call_site == site)
    );
    assert_eq!(file.fragments().len(), 2);
    assert!(matches!(file.fragments().root().root(), FragmentRoot::File));
}

#[test]
fn run_root_yields_only_its_executable_operand() {
    let file = parse(b"#run f();\n#run { f(); }\nF :: #run g();\n");
    let runs: Vec<_> = file
        .outline()
        .roots()
        .iter()
        .filter(|root| matches!(root.kind, MandatoryKind::Run(_)))
        .copied()
        .collect();
    assert_eq!(runs.len(), 3, "{}", dump_outline(&file));
    for (index, root) in runs.into_iter().enumerate() {
        let fragment = file.lower_run_operand(root).expect("run operand");
        if index == 1 {
            assert!(
                matches!(fragment.root(), FragmentRoot::Statement(id) if matches!(fragment.stmt(id), StmtView::Block { .. })),
                "{}",
                dump_fragment(&fragment)
            );
        } else {
            assert!(
                matches!(fragment.root(), FragmentRoot::Expression(id) if matches!(fragment.expr(id), ExprView::Call { .. })),
                "{}",
                dump_fragment(&fragment)
            );
        }
    }
}

#[test]
fn long_infix_chain_has_one_node_per_operation_and_operand() {
    let addends = 256;
    let expression = std::iter::repeat_n("1", addends)
        .collect::<Vec<_>>()
        .join(" + ");
    let file = parse(format!("main :: () -> int {{ return {expression}; }}").as_bytes());
    let body = file.lower_procedure_body(only(&file, "main")).unwrap();
    assert_eq!(body.expr_ids().len(), addends * 2 - 1);
    assert!(matches!(
        body.expr(body.expr_ids().next_back().unwrap()),
        ExprView::Binary {
            op: Operator::Plus,
            ..
        }
    ));
}

#[test]
fn quoted_module_operands_do_not_schedule_file_effects() {
    let file = parse(
        br#"
        code :: #code { #import "Captured"; #load "captured.jai"; }
        #run,host { #import "Host"; }
        #load "selected.jai";
        Source :: #import "Source";
    "#,
    );
    let kinds = file
        .outline()
        .roots()
        .iter()
        .map(|root| root.kind)
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            MandatoryKind::HostRun(ResultUse::Prefix(0)),
            MandatoryKind::HostImport,
            MandatoryKind::Load,
            MandatoryKind::Import
        ],
        "{}",
        dump_outline(&file)
    );
}

#[test]
fn a_bound_import_keeps_its_conditional_ancestor() {
    let file = parse(b"#if OS == .LINUX { POSIX :: #import \"POSIX\"; }");
    let decl = file.outline().declaration(only(&file, "POSIX")).unwrap();
    let roots: Vec<_> = file
        .outline()
        .roots()
        .iter()
        .filter(|root| root.kind == MandatoryKind::Import)
        .collect();
    assert_eq!(roots.len(), 1, "{}", dump_outline(&file));
    assert!(roots[0].branch.is_some());
    assert_eq!(roots[0].branch, decl.branch);
    assert_eq!(roots[0].syntax, decl.syntax);
}

#[test]
fn anonymous_enum_backing_and_body_anchor_survive_type_lowering() {
    let file = parse(b"S :: struct { flags: enum_flags u32 { A :: 1; }; }");
    let head = file.lower_declaration(only(&file, "S")).unwrap();
    let FragmentRoot::Declaration(decl) = head.root() else {
        panic!("expected declaration");
    };
    let Initializer::Aggregate(owner) = head.declaration(decl).initializer else {
        panic!("expected struct");
    };
    let body = head.lower_aggregate_body(owner).unwrap();
    let FragmentRoot::Statement(block) = body.root() else {
        panic!("expected struct block");
    };
    let StmtView::Block { statements } = body.stmt(block) else {
        panic!("expected block");
    };
    let StmtView::Decl { decl } = body.stmt(body.list(statements).next().unwrap()) else {
        panic!("expected field");
    };
    let DeclTarget::Bind { ty: Some(ty), .. } = body.declaration(decl).targets[0] else {
        panic!("expected field type");
    };
    let TypeExprView::AnonymousAggregate { aggregate: id } = body.ty(ty) else {
        panic!("expected anonymous enum flags");
    };
    let aggregate = body.aggregate(id);
    assert_eq!(aggregate.kind, TypeSyntaxAggregateKind::EnumFlags);
    let TypeExprView::Named { path } = body.ty(aggregate.backing.expect("explicit backing")) else {
        panic!("expected named backing type");
    };
    assert_eq!(body.list(path).collect::<Vec<_>>(), [SymId::U32]);
    assert!(body.lower_aggregate_body(id).is_some());
}

#[test]
fn typed_run_initializer_is_kept_as_an_effect_site() {
    let file = parse(b"main :: () { value: s64 = #run f(); }");
    let body = file.lower_procedure_body(only(&file, "main")).unwrap();
    let FragmentRoot::Statement(block) = body.root() else {
        panic!("expected procedure block");
    };
    let StmtView::Block { statements } = body.stmt(block) else {
        panic!("expected block");
    };
    let StmtView::Decl { decl } = body.stmt(body.list(statements).next().unwrap()) else {
        panic!("expected local");
    };
    let Initializer::Values(list) = body.declaration(decl).initializer else {
        panic!("expected initializer");
    };
    let value = body.list(list).next().unwrap();
    let ExprView::Directive { directive } = body.expr(value) else {
        panic!("lost #run wrapper:\n{}", dump_fragment(&body));
    };
    let directive = body.directive(directive);
    assert_eq!(directive.kind, DirectiveKind::Run);
    assert!(matches!(
        body.expr(body.list(directive.arguments).next().unwrap()),
        ExprView::Call { .. }
    ));
}

#[test]
fn startup_prefixes_bind_to_the_exact_procedure_inside_their_branch() {
    let file = parse(
        br#"
        #if true {
            #program_export "main"
            #entry_point
            #runtime_support
            main :: () -> s32 #c_call { return 0; }
            #if false { reachable_name :: 7; }
        } else { other :: 9; }
    "#,
    );
    let outline = file.outline();
    let procedure = outline.declaration(only(&file, "main")).unwrap();
    assert_eq!(procedure.kind, DeclKind::Proc);
    assert!(procedure.runtime_support);
    let branch = procedure.branch.unwrap();
    let names: Vec<_> = outline
        .branch_declarations(branch)
        .unwrap()
        .iter()
        .map(|decl| decl.name)
        .collect();
    assert_eq!(names, [SymId::MAIN, SymId::intern("reachable_name")]);
    let mut kinds = Vec::new();
    for &root in outline
        .roots()
        .iter()
        .filter(|root| root.kind == MandatoryKind::ProgramExport)
    {
        assert_eq!(root.syntax, procedure.syntax);
        assert_eq!(root.branch, Some(branch));
        let lowered = file.lower_mandatory(root).unwrap();
        let FragmentRoot::Statement(stmt) = lowered.root() else {
            panic!("expected a directive statement");
        };
        let StmtView::Directive { directive } = lowered.stmt(stmt) else {
            panic!("expected a directive");
        };
        let directive = lowered.directive(directive);
        kinds.push(directive.kind);
        if directive.kind == DirectiveKind::ProgramExport {
            assert_eq!(lowered.text(directive.raw_arguments[0]), b"\"main\"");
        }
    }
    assert_eq!(kinds, [
        DirectiveKind::ProgramExport,
        DirectiveKind::EntryPoint
    ]);
}

#[test]
fn entry_point_selection_and_entry_calls_are_distinct() {
    let file =
        parse(b"#entry_point selected :: () -> s32 { return 7; } start :: () -> s32 #entry_point;");
    let selectors: Vec<_> = file
        .outline()
        .roots()
        .iter()
        .filter(|root| root.kind == MandatoryKind::ProgramExport)
        .map(|root| root.syntax)
        .collect();
    assert_eq!(selectors, [file
        .outline()
        .declaration(only(&file, "selected"))
        .unwrap()
        .syntax]);
    for (name, reference) in [("selected", false), ("start", true)] {
        let header = file.lower_declaration(only(&file, name)).unwrap();
        let FragmentRoot::Declaration(decl) = header.root() else {
            panic!("expected declaration")
        };
        let Initializer::Procedure(proc) = header.declaration(decl).initializer else {
            panic!("expected procedure")
        };
        assert_eq!(
            header
                .procedure(proc)
                .modifiers
                .iter()
                .any(|modifier| modifier.kind == DirectiveKind::EntryPoint),
            reference
        );
    }
}

#[test]
fn push_context_keeps_the_value_and_nested_startup_call() {
    let file = parse(b"start :: () { push_context first_thread_context { __program_main(); } push_context,defer_pop first_thread_context; push_context,defer_pop; }");
    let fragment = file.lower_procedure_body(only(&file, "start")).unwrap();
    let FragmentRoot::Statement(root) = fragment.root() else {
        panic!("expected a body");
    };
    let StmtView::Block { statements } = fragment.stmt(root) else {
        panic!("expected a block");
    };
    let statements: Vec<_> = fragment
        .list(statements)
        .map(|id| fragment.stmt(id))
        .collect();
    let [
        StmtView::PushContext {
            defer_pop: false,
            value: Some(value),
            body: Some(body),
            ..
        },
        StmtView::PushContext {
            defer_pop: true,
            value: Some(_),
            body: None,
            ..
        },
        StmtView::PushContext {
            defer_pop: true,
            value: None,
            body: None,
            ..
        },
    ] = statements.as_slice()
    else {
        panic!("{}", dump_fragment(&fragment));
    };
    assert!(
        matches!(fragment.expr(*value), ExprView::Ident { symbol, .. } if symbol.as_str() == "first_thread_context")
    );
    let StmtView::Block { statements } = fragment.stmt(*body) else {
        panic!("expected push_context block");
    };
    let StmtView::Expr { values } = fragment.stmt(fragment.list(statements).next().unwrap()) else {
        panic!("expected startup call");
    };
    let ExprView::Call { callee, .. } = fragment.expr(fragment.list(values).next().unwrap()) else {
        panic!("expected startup call");
    };
    assert!(
        matches!(fragment.expr(callee), ExprView::Ident { symbol, .. } if symbol.as_str() == "__program_main")
    );
}

#[test]
fn polymorphic_aggregate_keeps_modify_separate_from_its_members() {
    let file =
        parse(b"Guarded :: struct (T: Type) #modify { return size_of(T) > 0; } { value: T; }");
    let head = file.lower_declaration(only(&file, "Guarded")).unwrap();
    let FragmentRoot::Declaration(decl) = head.root() else {
        panic!("expected a declaration");
    };
    let Initializer::Aggregate(id) = head.declaration(decl).initializer else {
        panic!("expected an aggregate");
    };
    let aggregate = head.aggregate(id);
    assert!(aggregate.parameters.is_some());
    let modify = aggregate.modify.expect("#modify continuation");
    let range = head.syntax_span(modify).unwrap();
    assert_eq!(head.text(range), b"{ return size_of(T) > 0; }");
    assert_eq!(head.text(aggregate.body_range), b"{ value: T; }");
    assert_eq!(head.stmt_ids().len(), 0);
    let members = head.lower_aggregate_body(id).unwrap();
    drop(head);
    let guard = file.lower_syntax_body(modify).unwrap();
    assert!(guard.stmt_ids().any(|id| matches!(guard.stmt(id), StmtView::Return { values, .. } if guard.list(values).len() == 1)));
    assert!(
        members
            .stmt_ids()
            .any(|id| matches!(members.stmt(id), StmtView::Decl { .. }))
    );
}

#[test]
fn subfragments_share_rows_source_and_hygiene_after_the_parent_drops() {
    let file = parse(b"main :: () { for 0..1 { value := 3; return value + 2; } return 0; }");
    let main = only(&file, "main");
    let original = file.lower_procedure_body(main).unwrap();
    let body = original
        .stmt_ids()
        .find_map(|id| match original.stmt(id) {
            StmtView::For(row) => row.body,
            _ => None,
        })
        .expect("loop body");
    let StmtView::Block { statements } = original.stmt(body) else {
        panic!("loop body must be a block")
    };
    let (decl, returned) = {
        let mut statements = original.list(statements);
        let StmtView::Decl { decl } = original.stmt(statements.next().unwrap()) else {
            panic!("local declaration")
        };
        (decl, statements.next().unwrap())
    };
    let StmtView::Return { values, .. } = original.stmt(returned) else {
        panic!("return")
    };
    let expr = original.list(values).next().unwrap();
    let ExprView::Binary {
        op: Operator::Plus,
        lhs,
        rhs,
    } = original.expr(expr)
    else {
        panic!("addition")
    };

    let site = NodeRef {
        fragment: FragmentId::ROOT,
        index: 0,
    };
    let context = jai_intern::SyntaxContextId::from_u32(1);
    let original = original
        .instantiated(FragmentOrigin::Expand { call_site: site }, context)
        .with_node_contexts(
            NodeCtxOverrides::new(vec![(LocalNode::Expression(lhs), ROOT_SYNTAX_CONTEXT)]).unwrap(),
        );
    let stmt = original.subfragment(FragmentRoot::Statement(body)).unwrap();
    let value = stmt.subfragment(FragmentRoot::Expression(expr)).unwrap();
    let declaration = stmt.subfragment(FragmentRoot::Declaration(decl)).unwrap();
    assert!(Arc::ptr_eq(&original.data, &stmt.data));
    assert!(Arc::ptr_eq(&stmt.data, &value.data));
    assert_eq!(stmt.span(), original.stmt_span(body));
    assert_eq!(value.span(), original.expr_span(expr));
    assert_eq!(
        declaration.span(),
        original
            .syntax_span(original.declaration(decl).syntax)
            .unwrap()
    );
    assert_eq!(stmt.file(), file.file());
    assert_eq!(value.file(), file.file());
    assert!(matches!(stmt.origin(), FragmentOrigin::Expand { call_site } if call_site == site));
    assert_eq!(value.context(), context);

    for root in [
        FragmentRoot::Statement(LocalStmtId::from_u32(10_000)),
        FragmentRoot::Expression(LocalExprId::from_u32(10_000)),
        FragmentRoot::Declaration(LocalDeclId::from_u32(10_000)),
        FragmentRoot::File,
    ] {
        assert!(original.subfragment(root).is_none());
    }
    let file_root = file.fragments().root();
    assert_eq!(
        file_root.subfragment(FragmentRoot::File).unwrap().span(),
        file_root.span()
    );
    drop(original);
    drop(file);

    assert!(matches!(stmt.root(), FragmentRoot::Statement(id) if id == body));
    assert_eq!(stmt.text(stmt.span()), b"{ value := 3; return value + 2; }");
    assert!(
        matches!(stmt.stmt(returned), StmtView::Return { values, .. } if stmt.list(values).next() == Some(expr))
    );
    assert!(matches!(value.root(), FragmentRoot::Expression(id) if id == expr));
    assert_eq!(value.text(value.span()), b"value + 2");
    assert_eq!(
        value.node_context(LocalNode::Expression(lhs)),
        ROOT_SYNTAX_CONTEXT
    );
    assert_eq!(value.node_context(LocalNode::Expression(rhs)), context);
    assert!(
        matches!(value.expr(lhs), ExprView::Ident { symbol, .. } if symbol.as_str() == "value")
    );
    assert!(
        matches!(value.expr(rhs), ExprView::Literal { token, .. } if value.literal_bytes(token) == b"2")
    );
}

#[test]
fn stock_iterator_insertions_preserve_the_optional_remove_hook() {
    for (source, has_remove) in [
        (
            include_bytes!("../../../modules/Hash_Table/module.jai").as_slice(),
            true,
        ),
        (
            include_bytes!("../../../modules/Bit_Array/module.jai").as_slice(),
            false,
        ),
    ] {
        let file = parse(source);
        assert!(file.diagnostics().next().is_none());
        let body = file
            .lower_procedure_body(only(&file, "for_expansion"))
            .unwrap();
        let directive = body
            .stmt_ids()
            .find_map(|id| match body.stmt(id) {
                StmtView::Directive { directive }
                    if body.directive(directive).kind == DirectiveKind::Insert =>
                {
                    Some(directive)
                },
                _ => None,
            })
            .expect("stock iterator insertion");
        assert_eq!(
            body.directive(directive).position,
            Some(DirectivePosition::Statement)
        );
        let hook = body.insert_hook_body(directive, DirectiveInsertOptionKind::RemoveReplacement);
        assert_eq!(hook.is_some(), has_remove);
        if let Some(hook) = hook {
            let captured = body.subfragment(FragmentRoot::Statement(hook)).unwrap();
            let text = captured.text(captured.span());
            assert!(text.starts_with(b"{") && text.ends_with(b"}"));
            let StmtView::Block { statements } = captured.stmt(hook) else {
                panic!("remove hook block")
            };
            let mut statements = captured.list(statements);
            let guard = statements.next().expect("repeat removal check");
            let StmtView::If(guard) = captured.stmt(guard) else {
                panic!("remove hook guard")
            };
            assert_eq!(
                captured.text(captured.expr_span(guard.condition.unwrap())),
                b"entry.hash < FIRST_VALID_HASH"
            );
            let mut statements = statements.map(|id| {
                let StmtView::Expr { values } = captured.stmt(id) else {
                    panic!("hook statement")
                };
                captured.expr(captured.list(values).next().unwrap())
            });
            let Some(ExprView::Call { callee, args, .. }) = statements.next() else {
                panic!("remove hook call")
            };
            assert!(
                matches!(captured.expr(callee), ExprView::Ident { symbol, .. } if symbol.as_str() == "mark_removed")
            );
            assert_eq!(captured.list(args).len(), 1);
            let Some(ExprView::Binary {
                op: Operator::SubAssign,
                lhs,
                rhs,
            }) = statements.next()
            else {
                panic!("remove hook count update")
            };
            assert_eq!(captured.text(captured.expr_span(lhs)), b"table.count");
            assert_eq!(captured.text(captured.expr_span(rhs)), b"1");
            assert!(statements.next().is_none());
        }
    }
}

#[test]
fn escaped_insertion_control_keywords_lower_as_replacement_hooks() {
    let source = br"#insert (br\ eak = break, con\ tinue = continue, re\ move = remove) body";
    let (fragment, diagnostics) = Fragment::parse_generated_expression(
        FileId(44),
        source.as_slice().into(),
        FragmentOrigin::InsertText {
            site: NodeRef {
                fragment: FragmentId::ROOT,
                index: 3,
            },
        },
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let FragmentRoot::Expression(id) = fragment.root() else {
        panic!("expression root")
    };
    let ExprView::Directive { directive } = fragment.expr(id) else {
        panic!("generated #insert")
    };
    let hook = |kind| fragment.stmt(fragment.insert_hook_body(directive, kind).unwrap());
    use DirectiveInsertOptionKind::*;
    assert!(matches!(hook(BreakReplacement), StmtView::Break { .. }));
    assert!(matches!(
        hook(ContinueReplacement),
        StmtView::Continue { .. }
    ));
    assert!(matches!(hook(RemoveReplacement), StmtView::Remove { .. }));
}

#[test]
fn generated_roots_use_owned_bytes_and_their_own_diagnostic_coordinates() {
    let file = FileId(44);
    let site = NodeRef {
        fragment: FragmentId::ROOT,
        index: 3,
    };
    let origin = FragmentOrigin::InsertText { site };
    let source: Arc<[u8]> = Arc::from(&b"value := 1; return value;"[..]);
    let (fragment, diagnostics) =
        Fragment::parse_generated_statements(file, Arc::clone(&source).into(), origin);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert!(std::ptr::eq(fragment.source(), source.as_ref()));
    assert_eq!(fragment.file(), file);
    assert!(
        matches!(fragment.origin(), FragmentOrigin::InsertText { site: actual } if actual == site)
    );
    assert_eq!(fragment.text(fragment.span()), source.as_ref());
    let FragmentRoot::Statement(block) = fragment.root() else {
        panic!("statement sequence")
    };
    let StmtView::Block { statements } = fragment.stmt(block) else {
        panic!("generated block")
    };
    assert_eq!(fragment.list(statements).len(), 2);

    let expression = b"#insert (break = break stop) body";
    let (fragment, diagnostics) =
        Fragment::parse_generated_expression(file, expression.as_slice().into(), origin);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let FragmentRoot::Expression(id) = fragment.root() else {
        panic!("expression root")
    };
    let ExprView::Directive { directive } = fragment.expr(id) else {
        panic!("generated #insert")
    };
    assert_eq!(
        fragment.directive(directive).position,
        Some(DirectivePosition::Expression)
    );
    let hook = fragment
        .insert_hook_body(directive, DirectiveInsertOptionKind::BreakReplacement)
        .unwrap();
    assert!(
        matches!(fragment.stmt(hook), StmtView::Break { label: Some(name), .. } if name.as_str() == "stop")
    );

    let terminated = b"add(42, 8); // end";
    let (fragment, diagnostics) =
        Fragment::parse_generated_expression(file, terminated.as_slice().into(), origin);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(fragment.text(fragment.span()), b"add(42, 8)");
    assert_eq!(fragment.source(), terminated);
    let (_, extra_statement) =
        Fragment::parse_generated_expression(file, (&b"42; 9;"[..]).into(), origin);
    let (_, statements) =
        Fragment::parse_generated_statements(file, (&b"return +;"[..]).into(), origin);
    let (_, expression) =
        Fragment::parse_generated_expression(file, (&b"1 + 2 extra"[..]).into(), origin);
    let (_, empty) = Fragment::parse_generated_expression(file, (&b""[..]).into(), origin);
    for (diagnostics, start, end, message) in [
        (statements, 7, 8, "missing operand after `+`"),
        (expression, 6, 11, "trailing tokens after expression"),
        (extra_statement, 4, 5, "trailing tokens after expression"),
        (empty, 0, 0, "expected an operand"),
    ] {
        assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
        assert_eq!(
            diagnostics[0].location,
            Some((file, jai_base::TextRange::new(start, end)))
        );
        assert_eq!(diagnostics[0].code, "EXPRESSION");
        assert_eq!(diagnostics[0].message, message);
    }
}

#[test]
fn continued_names_agree_in_headers_and_replayed_bodies() {
    let file = parse(b"hel\\ lo :: 42; main :: () { return h\\\tello; }");
    only(&file, "hello");
    let body = file.lower_procedure_body(only(&file, "main")).unwrap();
    assert!(body.expr_ids().any(|id| matches!(body.expr(id), ExprView::Ident { symbol, .. } if symbol == SymId::intern("hello"))));
}

#[test]
fn prefix_and_postfix_as_both_lower_one_using_field() {
    let file = parse(b"S :: struct { #as using x: T; using #as y: U; using z: V; }");
    let head = file.lower_declaration(only(&file, "S")).unwrap();
    let FragmentRoot::Declaration(decl) = head.root() else {
        panic!()
    };
    let Initializer::Aggregate(owner) = head.declaration(decl).initializer else {
        panic!()
    };
    let body = head.lower_aggregate_body(owner).unwrap();
    let FragmentRoot::Statement(block) = body.root() else {
        panic!()
    };
    let StmtView::Block { statements } = body.stmt(block) else {
        panic!()
    };
    let fields = body
        .list(statements)
        .map(|id| {
            let StmtView::Using { using } = body.stmt(id) else {
                panic!("expected a single using field")
            };
            let field = body.using(using);
            assert_eq!(field.form, UsingForm::Field);
            let UsingOperand::Declaration(decl) = field.operand else {
                panic!()
            };
            let [DeclTarget::Bind { name, .. }] = body.declaration(decl).targets.as_slice() else {
                panic!()
            };
            (name.symbol.as_str(), field.as_conversion)
        })
        .collect::<Vec<_>>();
    assert_eq!(fields, [("x", true), ("y", true), ("z", false)]);
}

#[test]
fn live_body_views_share_syntax_without_pinning_dropped_bodies() {
    for src in ["f :: () { return; }", "f :: (x) => x + 1;"] {
        let file = parse(src.as_bytes());
        let header = file.lower_declaration(only(&file, "f")).unwrap();
        let FragmentRoot::Declaration(id) = header.root() else {
            panic!("expected a declaration")
        };
        let proc = match header.declaration(id).initializer {
            Initializer::Procedure(proc) => proc,
            Initializer::Values(list)
                if let ExprView::Lambda {
                    header: Some(proc), ..
                } = header.expr(header.list(list).next().unwrap()) =>
            {
                proc
            },
            _ => panic!("expected a procedure or arrow"),
        };
        let demand = || header.lower_procedure_body(proc).unwrap();
        let (first, second) = std::thread::scope(|scope| {
            let sibling = scope.spawn(demand);
            (demand(), sibling.join().unwrap())
        });
        assert!(Arc::ptr_eq(&first.data, &second.data), "{src}");
        let released = Arc::downgrade(&first.data);
        drop((first, second));
        assert!(released.upgrade().is_none());
        let replay = demand();
        assert!(replay.replay_diagnostics().is_empty());
    }
}

#[test]
fn while_selectors_survive_shared_authored_bodies() {
    let file = parse(b"f :: () { while outer := true { while false { continue outer; } } }");
    let proc = only(&file, "f");
    let instance = file.lower_procedure_body(proc).unwrap().instantiated(
        FragmentOrigin::Authored,
        jai_intern::SyntaxContextId::from_u32(3),
    );
    let body = file.lower_procedure_body(proc).unwrap();
    assert!(Arc::ptr_eq(&body.data, &instance.data));
    assert_ne!(body.context(), instance.context());
    let labels: Vec<_> = body
        .stmt_ids()
        .filter(|&id| matches!(body.stmt(id), StmtView::While { .. }))
        .map(|id| body.while_label(id))
        .collect();
    assert_eq!(labels, [None, Some(SymId::intern("outer"))]);
}

#[test]
fn replay_cache_preserves_invalid_cast_mode_location() {
    let source = b"main :: () { x := cast,audit_typo(s32) 3; }";
    let file = parse(source);
    assert_eq!(file.diagnostics().count(), 0);
    let original = file.lower_procedure_body(only(&file, "main")).unwrap();
    for _ in 0..2 {
        let body = file.lower_procedure_body(only(&file, "main")).unwrap();
        assert!(Arc::ptr_eq(&original.data, &body.data));
        let [issue] = body.replay_diagnostics() else {
            panic!("expected one parse error")
        };
        assert_eq!(issue.code, "CAST_MODE");
        assert_eq!(body.text(issue.location.unwrap().1), b"audit_typo");
    }
}

#[test]
fn only_a_bound_import_promotes_a_using_discard() {
    let file = parse(br#"using _ :: 1; using,except(hidden) _ :: (#import "M");"#);
    assert!(file.diagnostics().next().is_none());
    assert!(file.outline().lookup(SymId::UNDERSCORE).is_empty());
    let mut declarations = file.outline().declarations();
    let (_, alias) = declarations.next().unwrap();
    assert!(declarations.next().is_none());
    let roots = file.outline().roots();
    assert_eq!(
        roots
            .iter()
            .filter(|r| r.kind == MandatoryKind::Using)
            .count(),
        2
    );
    let import = roots
        .iter()
        .find(|r| r.kind == MandatoryKind::Import)
        .unwrap();
    assert_eq!(import.binding, RootBinding::Target(0));
    assert_eq!(import.syntax, alias.syntax);
}

#[test]
fn file_and_generated_discards_retain_the_annotation() {
    let source = b"_, b : s64 = pair();";
    let file = parse(source);
    let head = file.lower_declaration(only(&file, "b")).unwrap();
    let FragmentRoot::Declaration(id) = head.root() else {
        panic!("file declaration")
    };
    assert!(matches!(
        head.declaration(id).targets[0],
        DeclTarget::Bind { ty: Some(_), .. }
    ));

    let (body, diagnostics) = Fragment::parse_generated_statements(
        FileId(12),
        source.as_slice().into(),
        FragmentOrigin::InsertText {
            site: NodeRef {
                fragment: FragmentId::ROOT,
                index: 0,
            },
        },
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let FragmentRoot::Statement(block) = body.root() else {
        panic!("generated statements")
    };
    let StmtView::Block { statements } = body.stmt(block) else {
        panic!("block")
    };
    let StmtView::Decl { decl } = body.stmt(body.list(statements).next().unwrap()) else {
        panic!("local declaration")
    };
    assert!(matches!(
        body.declaration(decl).targets[0],
        DeclTarget::Bind { ty: Some(_), .. }
    ));
}
