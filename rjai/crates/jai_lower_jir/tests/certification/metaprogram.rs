//! Certified control-flow and storage witnesses for checked inline programs.

use jai_check::rules::conversions::Conversion;
use jai_check::{
    CheckedControl, CheckedExpansion, CheckedForExpansion, CheckedInsertion, OuterLocal,
};
use jai_ir::{DirectiveKind, InsertHook, LiteralKind, NodeRef, ROOT_SYNTAX_CONTEXT, ScopeId};
use jai_jir::{CastKind, Function, Terminator};

use super::*;

fn authored(pool: &InternPool, source: &'static [u8]) -> (Fixture, IrFile) {
    (fixture(pool).0, IrFile::parse(FILE, source.into()))
}

fn body(pool: &InternPool, file: &IrFile, name: &str, id: u32, returns: &[TypeId]) -> Body {
    let id = FragmentId::from_u32(id);
    let ir = file
        .lower_procedure_body(file.outline().lookup(SymId::intern(name))[0])
        .unwrap();
    let signature = pool.intern_proc_sig(&ProcSig {
        returns: returns.iter().copied().collect(),
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let mut ready = CheckedBody::empty(ProcId::from_u32(0), 0, id, ir.expr_ids().len());
    for expr in ir.expr_ids() {
        let ExprView::Literal { kind, token } = ir.expr(expr) else {
            continue;
        };
        let (ty, value) = match kind {
            LiteralKind::Bool(true) => (TypeId::BOOL, ConstId::TRUE),
            LiteralKind::Bool(false) => (TypeId::BOOL, ConstId::FALSE),
            LiteralKind::Number(_) => {
                let digits = std::str::from_utf8(ir.literal_bytes(token)).unwrap();
                let value = pool.intern_const(ConstView::I64(digits.parse().unwrap()));
                (TypeId::UNTYPED_INT, value)
            },
            _ => continue,
        };
        ready.expr_types[expr] = ty;
        ready.values.push((expr, value));
    }
    Body {
        ready,
        ir,
        signature,
    }
}

fn call(signature: ProcSigId) -> ResolvedCall {
    ResolvedCall {
        target: CallTarget::Direct(ProcId::from_u32(17)),
        signature,
        args: smallvec::SmallVec::new(),
        evaluation_order: smallvec::SmallVec::new(),
        pack: PackPlan::None,
    }
}

fn expand(facts: &mut Fixture, parent: &mut Body, child: Body) {
    let expr = parent
        .ir
        .expr_ids()
        .find(|&id| matches!(parent.ir.expr(id), ExprView::Call { .. }))
        .unwrap();
    parent.ready.expr_types[expr] = TypeId::VOID;
    parent.ready.calls.push((expr, call(child.signature)));
    let fragment = child.ready.fragment;
    facts.inline.push((fragment, child.ir));
    parent.ready.expansions.push((expr, CheckedExpansion {
        fragment,
        live_formals: Default::default(),
        arguments: Default::default(),
        assertion: false,
        body: Box::new(child.ready),
    }));
}

fn certified(pool: &InternPool, facts: &Fixture) -> CertifiedJirProgram {
    prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
        pool,
        facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    })
    .unwrap()
}

fn function(program: &CertifiedJirProgram) -> &Function {
    program.graph().functions().next().unwrap().1
}

fn bind(body: &mut Body, name: SymId, ty: TypeId, binding: Binding) {
    for expr in body.ir.expr_ids() {
        if matches!(body.ir.expr(expr), ExprView::Ident { symbol, .. } if symbol == name) {
            body.ready.expr_types[expr] = ty;
            body.ready.bindings.push((expr, binding));
        }
    }
}

fn local(name: SymId, ty: TypeId) -> LocalInfo {
    LocalInfo {
        name,
        ty,
        mutable: true,
        hidden_at: None,
        parameter: None,
        initializer: None,
    }
}

#[test]
fn a_two_frame_export_and_defer_share_the_callers_slot() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: () -> s64 { outer(); saved = 3; return saved; }
        outer :: () #expand { inner(); }
        inner :: () #expand { ``saved := 1; ``defer { ``saved = 2; } }
    ",
    );
    let mut inner = body(&pool, &file, "inner", 2, &[]);
    let mut outer = body(&pool, &file, "outer", 1, &[]);
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::S64]);
    let name = SymId::intern("saved");
    let slot = entry.ready.locals.push(local(name, TypeId::S64));
    bind(&mut entry, name, TypeId::S64, Binding::Local(slot));
    bind(&mut inner, name, TypeId::S64, Binding::OuterLocal {
        depth: 2,
        slot,
    });
    let decl = inner
        .ir
        .stmt_ids()
        .find_map(|stmt| match inner.ir.stmt(stmt) {
            StmtView::Decl { decl } => Some(decl),
            _ => None,
        })
        .unwrap();
    let initializer = inner
        .ready
        .values
        .iter()
        .find_map(|&(id, value)| matches!(pool.const_view(value), ConstView::I64(1)).then_some(id))
        .unwrap();
    let export = inner.ready.locals.push(LocalInfo {
        initializer: Some(initializer),
        ..local(name, TypeId::S64)
    });
    inner.ready.declarations.push((decl, Box::new([export])));
    inner
        .ready
        .outer_declarations
        .push((export, OuterLocal { depth: 2, slot }));
    let defer = inner
        .ir
        .stmt_ids()
        .find(|&stmt| matches!(inner.ir.stmt(stmt), StmtView::Defer { backticks: 2, .. }))
        .unwrap();
    inner
        .ready
        .controls
        .push((defer, CheckedControl::ExpandDefer {
            depth: 2,
            cycle: None,
        }));
    expand(&mut facts, &mut outer, inner);
    expand(&mut facts, &mut entry, outer);
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    let f = function(&program);
    let result = f
        .blocks
        .iter()
        .find_map(|block| match &block.terminator {
            Some(Terminator::Return { values }) => Some(values[0]),
            _ => None,
        })
        .unwrap();
    let load = f
        .instructions
        .iter()
        .find(|inst| inst.results.contains(&result))
        .unwrap();
    let InstructionKind::Load { place } = load.kind else {
        panic!("expected caller's saved local")
    };
    let stores: Vec<_> = f.instructions.iter().filter(|inst| matches!(inst.kind, InstructionKind::Store { place: target, .. } if target == place)).collect();
    assert_eq!(
        stores.len(),
        3,
        "initializer, caller assignment and defer must use the exact same slot"
    );
    assert!(stores[1].id.0 < load.id.0 && load.id.0 < stores[2].id.0);
    let cleanup = f
        .blocks
        .iter()
        .find(|block| block.instructions.contains(&stores[2].id))
        .unwrap();
    assert!(f.blocks.iter().any(|block| matches!(&block.terminator,
        Some(Terminator::ConditionalBranch { then_target, .. }) if *then_target == cleanup.id)));
}

#[test]
fn local_static_if_splices_defer_into_the_surrounding_scope() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: (value: s64) -> s64 {
            #if true { defer { value = 2; } }
            value = 3;
            return value;
        }
    ",
    );
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::S64]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::S64],
        ..pool.proc_sig(entry.signature).clone()
    });
    let name = SymId::intern("value");
    let slot = entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(name, TypeId::S64)
    });
    bind(&mut entry, name, TypeId::S64, Binding::Local(slot));
    let (stmt, arm) = entry
        .ir
        .stmt_ids()
        .find_map(|id| match entry.ir.stmt(id) {
            StmtView::If(node) => Some((id, node.yes)),
            _ => None,
        })
        .unwrap();
    entry
        .ready
        .controls
        .push((stmt, CheckedControl::StaticBranch(arm)));
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    let f = function(&program);
    let [block] = f.blocks.as_slice() else {
        panic!("#if has no runtime branch")
    };
    let Some(Terminator::Return { values }) = &block.terminator else {
        panic!("missing return")
    };
    let f_insts = || {
        block
            .instructions
            .iter()
            .map(|id| &f.instructions[id.0 as usize])
    };
    let captured = f_insts()
        .position(|inst| inst.results.contains(&values[0]))
        .unwrap();
    let last_store = f_insts()
        .rposition(|inst| matches!(inst.kind, InstructionKind::Store { .. }))
        .unwrap();
    assert!(
        captured < last_store,
        "the defer runs after the authored return read"
    );
}

#[test]
fn modify_returns_final_binders_for_authored_bare_and_implicit_returns() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        explicit :: (value: s64) { defer { value = 9; } return false; }
        bare :: (value: s64) { defer { value = 9; } return; }
        implicit :: (value: s64) { defer { value = 9; } }
    ",
    );
    for name in ["explicit", "bare", "implicit"] {
        let mut entry = body(&pool, &file, name, 0, &[
            TypeId::BOOL,
            TypeId::STRING,
            TypeId::S64,
        ]);
        entry.signature = pool.intern_proc_sig(&ProcSig {
            params: smallvec::smallvec![TypeId::S64],
            ..pool.proc_sig(entry.signature).clone()
        });
        let value = SymId::intern("value");
        let slot = entry.ready.locals.push(LocalInfo {
            parameter: Some(jai_check::FormalId::from_u32(0)),
            ..local(value, TypeId::S64)
        });
        bind(&mut entry, value, TypeId::S64, Binding::Local(slot));
        entry.ready.result = jai_check::BodyResult::Modify(entry.signature);
        facts.bodies = vec![entry];
        let program = certified(&pool, &facts);
        let f = function(&program);
        let Some(Terminator::Return { values }) = &f.blocks[0].terminator else {
            panic!("missing modify return")
        };
        let [accepted, reason, output] = values.as_slice() else {
            panic!("missing binder output")
        };
        let def = |result| {
            f.instructions
                .iter()
                .find(|inst| inst.results.contains(result))
                .unwrap()
        };
        assert!(matches!(
            def(accepted).kind,
            InstructionKind::Constant { .. }
        ));
        assert!(matches!(def(reason).kind, InstructionKind::Constant { .. }));
        let InstructionKind::Load { place } = def(output).kind else {
            panic!("missing final binder load")
        };
        let stores: Vec<_> = f.instructions.iter().filter(|inst| matches!(inst.kind, InstructionKind::Store { place: target, .. } if target == place)).collect();
        assert_eq!(stores.len(), 2);
        assert!(
            stores[1].id.0 < def(output).id.0,
            "{name}: output must observe deferred mutation"
        );
    }
}

#[test]
fn for_expansion_remove_uses_the_checked_insertion_hook() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: (container: Node) -> s64 { for container {} return 7; }
        iterator :: (container: Node, body: Code, flags: s64) #expand {
            while true {
                #insert body;
                continue;
                break;
            }
        }
        captured :: () { remove; }
    ",
    );
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::S64]);
    let mut iterator = body(&pool, &file, "iterator", 1, &[]);
    let mut captured = body(&pool, &file, "captured", 2, &[]);
    let node = facts.node.ty;
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![node],
        ..pool.proc_sig(entry.signature).clone()
    });
    iterator.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![node, TypeId::CODE, TypeId::S64],
        flags: ProcFlags::EXPAND | ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let container = SymId::intern("container");
    let slot = entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(container, node)
    });
    bind(&mut entry, container, node, Binding::Local(slot));
    let (stmt, iteration) = entry
        .ir
        .stmt_ids()
        .find_map(|id| match entry.ir.stmt(id) {
            StmtView::For(node) => Some((id, node.iteration.unwrap())),
            _ => None,
        })
        .unwrap();
    let mut call = call(iterator.signature);
    for (source, ty) in [
        (ArgSource::Actual(iteration), node),
        (
            ArgSource::DefaultConstant(
                pool.intern_const(ConstView::Code(jai_check::CodeId::from_u32(0))),
            ),
            TypeId::CODE,
        ),
        (ArgSource::DefaultConstant(ConstId::ZERO_I64), TypeId::S64),
    ] {
        call.args.push(ResolvedArg {
            source,
            spread: false,
            conversion: ConversionPlan::identity(ty),
        });
    }
    call.evaluation_order = smallvec::smallvec![0, 1, 2];
    let insert = iterator
        .ir
        .stmt_ids()
        .find_map(|id| match iterator.ir.stmt(id) {
            StmtView::Directive { directive }
                if iterator.ir.directive(directive).kind == DirectiveKind::Insert =>
            {
                Some(directive)
            },
            _ => None,
        })
        .unwrap();
    let break_stmt = iterator
        .ir
        .stmt_ids()
        .find(|&id| matches!(iterator.ir.stmt(id), StmtView::Break { .. }))
        .unwrap();
    let remove = captured
        .ir
        .stmt_ids()
        .find(|&id| matches!(captured.ir.stmt(id), StmtView::Remove { .. }))
        .unwrap();
    bind_loop_exits(&mut iterator);
    let replacement = InsertHook {
        body: NodeRef {
            fragment: iterator.ready.fragment,
            index: break_stmt.to_u32(),
        },
        scope: ScopeId::from_u32(0),
        context: ROOT_SYNTAX_CONTEXT,
    };
    captured
        .ready
        .controls
        .push((remove, CheckedControl::LoopHook(replacement)));
    let fragment = captured.ready.fragment;
    facts.inline.push((fragment, captured.ir));
    iterator.ready.insertions.push((insert, CheckedInsertion {
        for_author: None,
        body: Box::new(captured.ready),
    }));
    let fragment = iterator.ready.fragment;
    facts.inline.push((fragment, iterator.ir));
    entry
        .ready
        .controls
        .push((stmt, CheckedControl::ForExpansion));
    entry.ready.for_expansions.push((stmt, CheckedForExpansion {
        iteration,
        address: false,
        call,
        expansion: CheckedExpansion {
            fragment,
            live_formals: Default::default(),
            arguments: smallvec::smallvec![jai_check::ArgumentDemand::Skip; 3],
            assertion: false,
            body: Box::new(iterator.ready),
        },
    }));
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    let f = function(&program);
    let (body, after) = f
        .blocks
        .iter()
        .find_map(|block| match &block.terminator {
            Some(Terminator::ConditionalBranch {
                then_target,
                else_target,
                ..
            }) => Some((*then_target, *else_target)),
            _ => None,
        })
        .unwrap();
    assert!(
        matches!(f.blocks[body.0 as usize].terminator, Some(Terminator::Branch { target, .. }) if target == after)
    );
}

#[test]
fn enum_flag_comparison_emits_zero_at_the_checked_enum_type() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        b"entry :: (flags: Log_Flags) -> bool { return flags != 0; }",
    );
    let nominal = pool.register_nominal(NominalDecl {
        kind: NominalKind::Enum,
        name: SymId::intern("Log_Flags"),
        file: FILE,
        range: TextRange::new(0, 0),
        parent: None,
        template: None,
    });
    let ty = pool.nominal(nominal).ty;
    let layout = StructLayout::enumeration(FieldLayoutInput::new(4, 4)).unwrap();
    pool.publish_nominal_layout(ty, layout.clone()).unwrap();
    facts.node = AggregateShape {
        assertions: Box::new([]),
        associated: Box::new([]),
        promotions: Box::new([]),
        alignment: Default::default(),
        nominal,
        ty,
        metadata: Default::default(),
        kind: AggregateKind::EnumFlags,
        layout,
        fields: [].into_iter().collect(),
        backing: Some(TypeId::U32),
        tagged: false,
        default_conflict: None,
        variants: [].into_iter().collect(),
    };
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::BOOL]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![ty],
        ..pool.proc_sig(entry.signature).clone()
    });
    let name = SymId::intern("flags");
    let slot = entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(name, ty)
    });
    bind(&mut entry, name, ty, Binding::Local(slot));
    let (compare, zero) = entry
        .ir
        .expr_ids()
        .find_map(|id| match entry.ir.expr(id) {
            ExprView::Binary { rhs, .. } => Some((id, rhs)),
            _ => None,
        })
        .unwrap();
    entry.ready.expr_types[compare] = TypeId::BOOL;
    entry.ready.conversions.push((zero, ConversionPlan {
        kind: Conversion::EnumRepr,
        ..ConversionPlan::identity(ty)
    }));
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    let f = function(&program);
    let (lhs, rhs) = f
        .instructions
        .iter()
        .find_map(|inst| match inst.kind {
            InstructionKind::Compare { lhs, rhs, .. } => Some((lhs, rhs)),
            _ => None,
        })
        .unwrap();
    assert_eq!(f.values[lhs.0 as usize].ty, f.values[rhs.0 as usize].ty);
    assert!(
        f.instructions.iter().any(|inst| inst.results.contains(&rhs)
            && matches!(inst.kind, InstructionKind::Constant { .. }))
    );
    assert!(
        !f.instructions
            .iter()
            .any(|inst| matches!(inst.kind, InstructionKind::Cast {
                kind: CastKind::Distinct,
                ..
            }))
    );
}

#[test]
fn external_type_denotations_and_authored_type_results_share_the_ctfe_image() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(&pool, b"entry :: (input: Type) -> Type { return u64; }");
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::TYPE]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::TYPE],
        ..pool.proc_sig(entry.signature).clone()
    });
    entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(SymId::intern("input"), TypeId::TYPE)
    });
    bind(
        &mut entry,
        SymId::intern("u64"),
        TypeId::TYPE,
        Binding::Const(pool.intern_const(ConstView::Type(TypeId::U64))),
    );
    facts.bodies = vec![entry];
    let header = reflection_record(&pool, "Type_Info", &[
        ("type", TypeId::U32),
        ("runtime_size", TypeId::S64),
    ]);
    let integer = reflection_record(&pool, "Type_Info_Integer", &[
        ("info", header.ty),
        ("signed", TypeId::BOOL),
    ]);
    facts.abi.extend([
        (AbiType::TypeInfo, header),
        (AbiType::Descriptor("Type_Info_Integer"), integer),
    ]);
    let owner = MetadataOwnerId(1);
    let (program, remap) = jai_lower_jir::prepare_ctfe_with_types(
        &CtfePlan { entry: ENTRY },
        &LowerInputs {
            pool: &pool,
            facts: &facts,
            target: TargetSpec::linux_x86_64(),
            execution_owner: owner,
        },
        &[TypeId::U32, TypeId::U32],
        &mut jai_lower_jir::DescriptorPublisher::default(),
    )
    .unwrap();
    let infos = program.image().execution_type_infos().unwrap();
    let data = remap.type_info_data().unwrap();
    let sibling = program.image().source_stores().builder();
    let roots: Vec<_> = [TypeId::U32, TypeId::U64]
        .into_iter()
        .map(|clean| {
            let backend = remap.clean_to_backend(clean).unwrap();
            assert!(program.image().get_type(backend).is_some());
            let record = infos
                .record_of(backend, &TargetSpec::linux_x86_64())
                .unwrap();
            let info = program.image().get_type_info(owner, record).unwrap();
            assert_eq!(remap.result_types().resolve(info.source.ty), Some(clean));
            let foreign = sibling.records().type_reference(backend).unwrap();
            assert_eq!(remap.result_types().resolve(foreign), None);
            let symbol = record.image_symbol();
            assert!(data.roots.iter().any(|root| root.symbol == symbol));
            backend
        })
        .collect();
    assert_ne!(roots[0], roots[1]);
}

#[test]
fn compiler_message_layouts_are_rooted_without_canonicalizing_user_names() {
    use jai_semantic_model::{
        AggregateKind as BackendKind, NominalDefinitionIdentity, PrimitiveType, Type,
        admitted_nested_aggregate_name,
    };

    let prepare = |compiler_records, with_types| {
        let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
        let (mut facts, _) = fixture(&pool);
        let kind = message_field_enum(&pool, "Message_Kind");
        let message = reflection_record(&pool, "Message", &[
            ("kind", kind.ty),
            ("workspace", TypeId::S64),
        ]);
        let pointer = pool.intern_type(TypeView::Pointer {
            pointee: message.ty,
        });
        // The enum is a checked shape, not an independently selected ABI record.
        facts
            .abi
            .push((AbiType::Descriptor("fixture_message_kind"), kind));
        let (source, parameter) = if compiler_records {
            let module_type = message_field_enum(&pool, "Import_Module_Type");
            let import = reflection_record(&pool, "Message_Import", &[
                ("m", message.ty),
                ("module_type", module_type.ty),
                ("module_name", TypeId::STRING),
                ("fully_pathed_filename", TypeId::STRING),
            ]);
            let import_ptr = pool.intern_type(TypeView::Pointer { pointee: import.ty });
            // Neither the signature nor the body references this subtype.
            let file = reflection_record(&pool, "Message_File", &[
                ("m", message.ty),
                ("fully_pathed_filename", TypeId::STRING),
                ("enclosing_import", import_ptr),
                ("from_a_string", TypeId::BOOL),
            ]);
            facts.abi.extend([
                (
                    AbiType::Descriptor("fixture_import_module_type"),
                    module_type,
                ),
                (AbiType::Descriptor("Message"), message),
                (AbiType::Descriptor("Message_File"), file),
                (AbiType::Descriptor("Message_Import"), import),
            ]);
            (
                b"entry :: (message: *Message) { return; }".as_slice(),
                pointer,
            )
        } else {
            let ty = message.ty;
            facts.node = message;
            // A by-value argument makes this user record's field layout live,
            // so the negative assertion can't pass on an unselected enum.
            (b"entry :: (message: Message) { return; }".as_slice(), ty)
        };
        let file = IrFile::parse(FILE, source.into());
        let mut entry = body(&pool, &file, "entry", 0, &[]);
        entry.signature = pool.intern_proc_sig(&ProcSig {
            params: smallvec::smallvec![parameter],
            ..pool.proc_sig(entry.signature).clone()
        });
        entry.ready.locals.push(LocalInfo {
            parameter: Some(jai_check::FormalId::from_u32(0)),
            ..local(SymId::intern("message"), parameter)
        });
        facts.bodies = vec![entry];
        if with_types {
            let (program, remap) = jai_lower_jir::prepare_ctfe_with_types(
                &CtfePlan { entry: ENTRY },
                &LowerInputs {
                    pool: &pool,
                    facts: &facts,
                    target: TargetSpec::linux_x86_64(),
                    execution_owner: MetadataOwnerId(1),
                },
                &[],
                &mut jai_lower_jir::DescriptorPublisher::default(),
            )
            .unwrap();
            assert!(
                remap.type_info_data().is_none(),
                "ABI layouts alone need no data encoding"
            );
            program
        } else {
            certified(&pool, &facts)
        }
    };

    for with_types in [false, true] {
        let program = prepare(true, with_types);
        let image = program.image();
        for name in ["Message", "Message_File", "Message_Import"] {
            let definition = image
                .aggregates()
                .find_canonical(BackendKind::Struct, name)
                .unwrap();
            let record = image.get_aggregate(definition).unwrap();
            assert!(matches!(record.source.unwrap().identity,
                NominalDefinitionIdentity::CompilerAbi { kind: BackendKind::Struct, name: issued }
                    if issued.as_str() == name));
            assert!(
                image
                    .demand_manifest()
                    .concrete_aggregates()
                    .contains(&definition),
                "{name} must retain its layout, not just its name"
            );
            let shape = Type::Aggregate {
                definition,
                arguments: Vec::new(),
            };
            let ty = image.types().find(&shape).unwrap();
            assert_eq!(image.get_type(ty), Some(&shape));
        }
        for (owner, field) in [("Message", "kind"), ("Message_Import", "module_type")] {
            let nested_name =
                admitted_nested_aggregate_name(owner, Some(field), BackendKind::Enum, 0);
            let id = image
                .aggregates()
                .find_canonical(BackendKind::Enum, &nested_name)
                .unwrap();
            let owner = image
                .aggregates()
                .find_canonical(BackendKind::Struct, owner)
                .unwrap();
            let field_ty = image
                .get_aggregate(owner)
                .unwrap()
                .resolved_fields()
                .unwrap()
                .iter()
                .find(|row| row.name == field)
                .unwrap()
                .payload
                .ty;
            assert!(
                matches!(image.get_type(field_ty), Some(Type::Aggregate { definition, .. }) if *definition == id)
            );
            let record = image.get_aggregate(id).unwrap();
            assert!(record.anonymous, "{nested_name} is a field-owned enum");
            assert!(matches!(record.source.unwrap().identity,
                NominalDefinitionIdentity::CompilerAbi { kind: BackendKind::Enum, name }
                    if name.as_str() == nested_name));
            assert_eq!(
                record.underlying.and_then(|ty| image.get_type(ty)),
                Some(&Type::Primitive(PrimitiveType::U8))
            );
        }
    }

    let program = prepare(false, false);
    let image = program.image();
    let ordinary = image
        .aggregates()
        .find_named(BackendKind::Struct, "Message")
        .unwrap();
    let record = image.get_aggregate(ordinary).unwrap();
    assert_eq!(record.key.source_fingerprint, 1);
    assert!(
        image
            .aggregates()
            .find_canonical(BackendKind::Struct, "Message")
            .is_none()
    );
    let user_kind = image
        .aggregates()
        .find_named(BackendKind::Enum, "Message_Kind")
        .unwrap();
    assert!(!image.get_aggregate(user_kind).unwrap().anonymous);
    let canonical_kind =
        admitted_nested_aggregate_name("Message", Some("kind"), BackendKind::Enum, 0);
    assert!(
        image
            .aggregates()
            .find_canonical(BackendKind::Enum, &canonical_kind)
            .is_none()
    );
}

fn message_field_enum(pool: &InternPool, name: &str) -> AggregateShape {
    let nominal = pool.register_nominal(NominalDecl {
        kind: NominalKind::Enum,
        name: SymId::intern(name),
        file: FILE,
        range: TextRange::new(0, 0),
        parent: None,
        template: None,
    });
    let ty = pool.nominal(nominal).ty;
    let layout = StructLayout::enumeration(FieldLayoutInput::new(1, 1)).unwrap();
    pool.publish_nominal_layout(ty, layout.clone()).unwrap();
    AggregateShape {
        assertions: Box::new([]),
        associated: Box::new([]),
        promotions: Box::new([]),
        alignment: Default::default(),
        nominal,
        ty,
        metadata: Default::default(),
        kind: AggregateKind::Enum,
        layout,
        fields: [].into_iter().collect(),
        backing: Some(TypeId::U8),
        tagged: false,
        default_conflict: None,
        variants: [jai_check::EnumVariant {
            name: Some(SymId::intern("UNINITIALIZED")),
            value: ConstId::ZERO_I64,
        }]
        .into_iter()
        .collect(),
    }
}

#[test]
fn multi_result_groups_call_once_and_store_only_selected_ordinals() {
    use jai_check::{CheckedMultiAssignment, MultiOutput, MultiTarget};
    use jai_ir::Operator;

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: () -> s32, bool {
            a, b := pair();
            a, _ = narrow();
            return a, b;
        }
        pair :: () -> s32, bool, u8 { return 7, true, 9; }
        narrow :: () -> s16, bool { return 8, false; }
    ",
    );
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::S32, TypeId::BOOL]);
    let mut pair = body(&pool, &file, "pair", 1, &[
        TypeId::S32,
        TypeId::BOOL,
        TypeId::U8,
    ]);
    let mut narrow = body(&pool, &file, "narrow", 2, &[TypeId::S16, TypeId::BOOL]);
    pair.ready.proc = ProcId::from_u32(1);
    narrow.ready.proc = ProcId::from_u32(2);
    for &(expr, value) in &pair.ready.values {
        let ty = match pool.const_view(value) {
            ConstView::I64(7) => TypeId::S32,
            ConstView::I64(9) => TypeId::U8,
            _ => continue,
        };
        pair.ready.expr_types[expr] = ty;
    }
    for &(expr, value) in &narrow.ready.values {
        if matches!(pool.const_view(value), ConstView::I64(8)) {
            narrow.ready.expr_types[expr] = TypeId::S16;
        }
    }
    let a = SymId::intern("a");
    let b = SymId::intern("b");
    let a_slot = entry.ready.locals.push(local(a, TypeId::S32));
    let b_slot = entry.ready.locals.push(local(b, TypeId::BOOL));
    bind(&mut entry, a, TypeId::S32, Binding::Local(a_slot));
    bind(&mut entry, b, TypeId::BOOL, Binding::Local(b_slot));
    let decl = entry
        .ir
        .stmt_ids()
        .find_map(|stmt| match entry.ir.stmt(stmt) {
            StmtView::Decl { decl } => Some(decl),
            _ => None,
        })
        .unwrap();
    let jai_ir::Initializer::Values(values) = entry.ir.declaration(decl).initializer else {
        panic!("expected a call initializer")
    };
    let declare_call = entry.ir.list(values).next().unwrap();
    let (assign, target, assign_call) = entry
        .ir
        .expr_ids()
        .find_map(|id| {
            let ExprView::Binary {
                op: Operator::Assign,
                lhs,
                rhs,
            } = entry.ir.expr(id)
            else {
                return None;
            };
            let ExprView::Tuple { values } = entry.ir.expr(lhs) else {
                return None;
            };
            Some((id, entry.ir.list(values).next().unwrap(), rhs))
        })
        .unwrap();
    for (expr, callee, ty) in [
        (declare_call, &pair, TypeId::S32),
        (assign_call, &narrow, TypeId::S16),
    ] {
        entry.ready.expr_types[expr] = ty;
        entry.ready.calls.push((expr, ResolvedCall {
            target: CallTarget::Direct(callee.ready.proc),
            ..call(callee.signature)
        }));
    }
    entry.ready.demanded_deps.extend([LEAF, RUN]);
    entry
        .ready
        .multi_declarations
        .push((decl, CheckedMultiAssignment {
            source: jai_check::MultiSource::Call(declare_call),
            outputs: Box::new([
                MultiOutput::Store {
                    target: MultiTarget::Local(a_slot),
                    conversion: ConversionPlan::identity(TypeId::S32),
                },
                MultiOutput::Store {
                    target: MultiTarget::Local(b_slot),
                    conversion: ConversionPlan::identity(TypeId::BOOL),
                },
            ]),
        }));
    entry
        .ready
        .multi_assignments
        .push((assign, CheckedMultiAssignment {
            source: jai_check::MultiSource::Call(assign_call),
            outputs: Box::new([
                MultiOutput::Store {
                    target: MultiTarget::Place(target),
                    conversion: ConversionPlan {
                        kind: Conversion::Numeric,
                        ..ConversionPlan::identity(TypeId::S32)
                    },
                },
                MultiOutput::Discard,
            ]),
        }));
    facts.bodies = vec![entry, pair, narrow];
    let program = certified(&pool, &facts);
    let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
        panic!("expected a callable root")
    };
    let f = program.raw_function(entry).unwrap();
    let calls: Vec<_> = f
        .instructions
        .iter()
        .filter(|i| matches!(i.kind, InstructionKind::Call { .. }))
        .collect();
    let [declaration, assignment] = calls.as_slice() else {
        panic!("one call per group")
    };
    assert_eq!(declaration.results.len(), 3);
    assert_eq!(assignment.results.len(), 2);
    let stores: Vec<_> = f
        .instructions
        .iter()
        .filter_map(|i| match i.kind {
            InstructionKind::Store { place, value } => Some((place, value)),
            _ => None,
        })
        .collect();
    let [(a, first), (b, second), (updated, converted)] = stores.as_slice() else {
        panic!("discarded results must not store")
    };
    assert_ne!(a, b);
    assert_eq!(a, updated);
    assert_eq!(
        (*first, *second),
        (declaration.results[0], declaration.results[1])
    );
    assert!(f.instructions.iter().any(|i| i.results.contains(converted)
        && matches!(i.kind, InstructionKind::Cast { value, kind: CastKind::Numeric, .. } if value == assignment.results[0])));
    assert_eq!(f.values[converted.0 as usize].ty, f.places[a.0 as usize].ty);
}

#[test]
fn allocator_member_uses_the_canonical_resizable_array_projection() {
    use jai_check::{Place, PlaceStep};
    use jai_jir::Projection;
    use jai_semantic_model::{AggregateKind as BackendKind, Type, descriptor_field_offset};

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: (arr: [..]u8, current: Allocator) -> Allocator {
            arr.allocator = current;
            return arr.allocator;
        }
        untouched :: (arr: [..]u8) { return; }
    ",
    );
    let proc = pool.intern_proc_sig(&ProcSig {
        returns: smallvec::smallvec![TypeId::PTR_VOID],
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let proc = pool.intern_type(TypeView::Procedure(proc));
    let allocator = reflection_record(&pool, "Allocator", &[
        ("proc", proc),
        ("data", TypeId::PTR_VOID),
    ]);
    let (allocator_ty, allocator_size) = (allocator.ty, allocator.layout.size);
    facts
        .abi
        .push((AbiType::Descriptor("Allocator"), allocator));
    let dyn_array = pool.intern_type(TypeView::DynArray { elem: TypeId::U8 });
    let slice = pool.intern_type(TypeView::Slice { elem: TypeId::U8 });
    let target = TargetSpec::linux_x86_64();
    let prepare = |facts: &Fixture| {
        prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
            pool: &pool,
            facts,
            target,
            execution_owner: MetadataOwnerId(1),
        })
    };

    for arr in [dyn_array, slice, TypeId::STRING] {
        let mut entry = body(&pool, &file, "entry", 0, &[allocator_ty]);
        entry.signature = pool.intern_proc_sig(&ProcSig {
            params: smallvec::smallvec![arr, allocator_ty],
            ..pool.proc_sig(entry.signature).clone()
        });
        for (position, name, ty) in [(0, "arr", arr), (1, "current", allocator_ty)] {
            let name = SymId::intern(name);
            let slot = entry.ready.locals.push(LocalInfo {
                parameter: Some(jai_check::FormalId::from_u32(position)),
                ..local(name, ty)
            });
            bind(&mut entry, name, ty, Binding::Local(slot));
        }
        for expr in entry.ir.expr_ids() {
            if let ExprView::Member {
                base: Some(base),
                name,
            } = entry.ir.expr(expr)
                && name == SymId::ALLOCATOR
            {
                // For the negative cases, deliberately inject the invalid checked step.
                entry.ready.expr_types[expr] = allocator_ty;
                entry.ready.places.push((expr, Place::Projection {
                    base,
                    path: smallvec::smallvec![PlaceStep::Allocator],
                }));
            }
        }
        facts.bodies = vec![entry];
        let prepared = prepare(&facts);
        if arr != dyn_array {
            assert!(matches!(
                prepared,
                Err(LowerError::Unsupported {
                    operation: "field not present in the selected descriptor",
                    ..
                })
            ));
            continue;
        }
        let program = prepared.unwrap();
        let image = program.image();
        let definition = image
            .aggregates()
            .find_canonical(BackendKind::Struct, "Allocator")
            .unwrap();
        let allocator = Type::Aggregate {
            definition,
            arguments: Vec::new(),
        };
        let allocator = image.types().find(&allocator).unwrap();
        let offset = descriptor_field_offset(&target, "allocator").unwrap();
        let f = function(&program);
        let mut projected = f.instructions.iter().filter_map(|inst| match inst.kind {
            InstructionKind::ProjectMember { result, .. } => Some(result),
            _ => None,
        });
        let write = projected.next().unwrap();
        let read = projected.next().unwrap();
        assert_eq!(projected.next(), None);
        for place in [write, read] {
            let row = &f.places[place.0 as usize];
            assert_eq!(row.ty, allocator);
            assert!(
                matches!(row.projections.as_slice(), [Projection::Member { field, ty, byte_offset, byte_size, .. }]
                if field == "allocator" && *ty == allocator && *byte_offset == offset && *byte_size == allocator_size)
            );
        }
        assert!(f.instructions.iter().any(
            |inst| matches!(inst.kind, InstructionKind::Store { place, .. } if place == write)
        ));
        assert!(
            f.instructions
                .iter()
                .any(|inst| matches!(inst.kind, InstructionKind::Load { place } if place == read))
        );
    }

    let mut entry = body(&pool, &file, "untouched", 0, &[]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![dyn_array],
        ..pool.proc_sig(entry.signature).clone()
    });
    facts.bodies = vec![entry];
    let program = prepare(&facts).unwrap();
    assert!(
        program
            .image()
            .aggregates()
            .find_canonical(BackendKind::Struct, "Allocator")
            .is_none()
    );
}

#[test]
fn bool_select_and_forwarded_results_keep_their_checked_types() {
    use jai_check::CheckedMultiReturn;
    use jai_semantic_model::ConstantValue;

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: (flag: bool) -> u64, bool { return pair(flag); }
        pair :: (flag: bool) -> u8, bool { return cast(u8) flag, flag; }
    ",
    );
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::U64, TypeId::BOOL]);
    let mut pair = body(&pool, &file, "pair", 1, &[TypeId::U8, TypeId::BOOL]);
    pair.ready.proc = ProcId::from_u32(1);
    let flag = SymId::intern("flag");
    for item in [&mut entry, &mut pair] {
        item.signature = pool.intern_proc_sig(&ProcSig {
            params: smallvec::smallvec![TypeId::BOOL],
            ..pool.proc_sig(item.signature).clone()
        });
        let slot = item.ready.locals.push(LocalInfo {
            parameter: Some(jai_check::FormalId::from_u32(0)),
            ..local(flag, TypeId::BOOL)
        });
        bind(item, flag, TypeId::BOOL, Binding::Local(slot));
    }
    let cast = pair
        .ir
        .expr_ids()
        .find(|&id| matches!(pair.ir.expr(id), ExprView::Cast { .. }))
        .unwrap();
    pair.ready.expr_types[cast] = TypeId::U8;
    pair.ready.conversions.push((cast, ConversionPlan {
        kind: Conversion::BoolToNumeric,
        ..ConversionPlan::identity(TypeId::U8)
    }));
    let (expr, flag_expr) = entry
        .ir
        .expr_ids()
        .find_map(|expr| match entry.ir.expr(expr) {
            ExprView::Call { args, .. } => Some((expr, entry.ir.list(args).next().unwrap().value)),
            _ => None,
        })
        .unwrap();
    entry.ready.expr_types[expr] = TypeId::U8;
    entry.ready.calls.push((expr, ResolvedCall {
        target: CallTarget::Direct(pair.ready.proc),
        args: smallvec::smallvec![ResolvedArg {
            source: ArgSource::Actual(flag_expr),
            conversion: ConversionPlan::identity(TypeId::BOOL),
            spread: false
        }],
        evaluation_order: smallvec::smallvec![0],
        ..call(pair.signature)
    }));
    entry.ready.demanded_deps.push(LEAF);
    let ret = entry
        .ir
        .stmt_ids()
        .find(|&id| matches!(entry.ir.stmt(id), StmtView::Return { .. }))
        .unwrap();
    entry.ready.multi_returns.push((ret, CheckedMultiReturn {
        call: expr,
        conversions: Box::new([
            ConversionPlan {
                kind: Conversion::Numeric,
                ..ConversionPlan::identity(TypeId::U64)
            },
            ConversionPlan::identity(TypeId::BOOL),
        ]),
    }));
    facts.bodies = vec![entry, pair];
    let program = certified(&pool, &facts);
    let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
        panic!("expected a callable root")
    };
    let f = program.raw_function(entry).unwrap();
    let mut calls = f
        .instructions
        .iter()
        .filter(|inst| matches!(inst.kind, InstructionKind::Call { .. }));
    let call = calls.next().unwrap();
    assert!(calls.next().is_none());
    let [first, second] = call.results.as_slice() else {
        panic!("expected both call results")
    };
    let Some(Terminator::Return { values }) = &f.blocks[0].terminator else {
        panic!("expected a forwarded return")
    };
    assert_eq!(values[1], *second);
    assert!(f.instructions.iter().any(|inst| inst.results.contains(&values[0])
        && matches!(inst.kind, InstructionKind::Cast { value, kind: CastKind::Numeric, .. } if value == *first)));
    let (_, pair) = program
        .graph()
        .functions()
        .find(|(key, _)| *key != entry)
        .unwrap();
    let select = pair
        .instructions
        .iter()
        .find(|inst| matches!(inst.kind, InstructionKind::Select { .. }))
        .unwrap();
    let InstructionKind::Select {
        then_value,
        else_value,
        ..
    } = select.kind
    else {
        unreachable!()
    };
    for (value, n) in [(then_value, 1), (else_value, 0)] {
        let inst = pair
            .instructions
            .iter()
            .find(|inst| inst.results.contains(&value))
            .unwrap();
        let InstructionKind::Constant { constant } = inst.kind else {
            panic!("expected the selected integer constant")
        };
        assert_eq!(
            program.image().get_constant(constant),
            Some(&ConstantValue::Integer(n.into()))
        );
        assert_eq!(
            pair.values[value.0 as usize].ty,
            pair.values[select.results[0].0 as usize].ty
        );
    }
}

#[test]
fn initializer_constants_select_one_synthetic_body_and_keep_null() {
    use jai_ir::Builtin;
    use jai_jir::ExecutableBodyOrigin;
    use jai_semantic_model::ConstantValue;

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: () { return saved_init, initializer_of(Node), initializer_of(u8); }
    ",
    );
    let mut fields = facts.node.fields.to_vec();
    fields[0].default = Some(ConstId::ONE_I64);
    facts.node.fields = fields.into_iter().collect();
    let requested = facts.node.ty;
    let init_signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::PTR_VOID],
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let pointer = pool.intern_type(TypeView::Procedure(init_signature));
    let intrinsic_signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::TYPE],
        returns: smallvec::smallvec![pointer],
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let mut entry = body(&pool, &file, "entry", 0, &[pointer; 3]);
    let initializer = pool.intern_const(ConstView::Initializer(requested));
    bind(
        &mut entry,
        SymId::intern("saved_init"),
        pointer,
        Binding::Const(initializer),
    );
    for expr in entry.ir.expr_ids() {
        let ExprView::Builtin { args, .. } = entry.ir.expr(expr) else {
            continue;
        };
        let arg = entry.ir.list(args).next().unwrap().value;
        let target = if matches!(entry.ir.expr(arg), ExprView::Ident { symbol, .. } if symbol.as_str() == "Node")
        {
            requested
        } else {
            TypeId::U8
        };
        entry.ready.expr_types[expr] = pointer;
        entry.ready.builtin_types.push((expr, target));
        entry.ready.values.push((
            expr,
            if target == requested {
                initializer
            } else {
                ConstId::NULL
            },
        ));
        entry.ready.calls.push((expr, ResolvedCall {
            target: CallTarget::Builtin(Builtin::InitializerOf),
            ..call(intrinsic_signature)
        }));
    }
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
        panic!("expected a callable root")
    };
    let f = program.raw_function(entry).unwrap();
    let refs: Vec<_> = f
        .instructions
        .iter()
        .filter_map(|inst| match &inst.kind {
            InstructionKind::FunctionRef { symbol, .. } => Some(symbol),
            _ => None,
        })
        .collect();
    let [bound, builtin] = refs.as_slice() else {
        panic!("expected two non-null references")
    };
    assert_eq!(bound, builtin);
    assert_eq!(
        program
            .graph()
            .functions()
            .filter(|(key, _)| matches!(
                key.origin,
                ExecutableBodyOrigin::GeneratedInitializer { .. }
            ))
            .count(),
        1
    );
    let Some(Terminator::Return { values }) = &f.blocks[0].terminator else {
        panic!("expected a return")
    };
    let null = f
        .instructions
        .iter()
        .find(|inst| inst.results.contains(&values[2]))
        .unwrap();
    let InstructionKind::Constant { constant } = null.kind else {
        panic!("null initializer must not take a function address")
    };
    assert_eq!(
        program.image().get_constant(constant),
        Some(&ConstantValue::Null)
    );
}

#[test]
fn unreferenced_local_procedure_declaration_has_no_executable_storage() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        b"entry :: () { local_proc :: () { return; } return; }",
    );
    let entry = body(&pool, &file, "entry", 0, &[]);
    assert!(entry.ir.stmt_ids().any(|id| {
        matches!(entry.ir.stmt(id), StmtView::Decl { decl }
            if matches!(entry.ir.declaration(decl).initializer, jai_ir::Initializer::Procedure(_)))
    }));
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    assert_eq!(program.graph().functions().count(), 1);
    assert!(function(&program).places.is_empty());
}

#[path = "checked_values.rs"]
mod checked_values;

#[test]
fn logical_compound_assignments_branch_before_evaluating_the_rhs() {
    use jai_ir::Operator;
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        b"entry :: (a:bool) -> bool { a &&= false; a ||= true; return a; }",
    );
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::BOOL]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::BOOL],
        ..pool.proc_sig(entry.signature).clone()
    });
    let a = SymId::intern("a");
    let slot = entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(a, TypeId::BOOL)
    });
    bind(&mut entry, a, TypeId::BOOL, Binding::Local(slot));
    for id in entry.ir.expr_ids() {
        let ExprView::Binary { op, .. } = entry.ir.expr(id) else {
            continue;
        };
        let op = match op {
            Operator::LogicalAndAssign => Operator::LogicalAnd,
            Operator::LogicalOrAssign => Operator::LogicalOr,
            _ => unreachable!(),
        };
        entry
            .ready
            .operations
            .push((id, jai_check::CheckedOperation::Compound(op)));
        entry.ready.expr_types[id] = TypeId::VOID;
    }
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    assert_eq!(
        function(&program)
            .blocks
            .iter()
            .filter(|b| matches!(b.terminator, Some(Terminator::ConditionalBranch { .. })))
            .count(),
        2
    );
}

#[test]
fn partial_runtime_array_initializes_the_whole_place() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(&pool, b"entry :: (v:s64) -> [5]s64 { return .{v}; }");
    let array = pool.intern_type(TypeView::FixedArray {
        elem: TypeId::S64,
        len: 5,
    });
    let mut entry = body(&pool, &file, "entry", 0, &[array]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::S64],
        ..pool.proc_sig(entry.signature).clone()
    });
    let v = SymId::intern("v");
    let slot = entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(v, TypeId::S64)
    });
    bind(&mut entry, v, TypeId::S64, Binding::Local(slot));
    let (literal, item) = entry
        .ir
        .expr_ids()
        .find_map(|id| {
            let ExprView::Aggregate { fields, .. } = entry.ir.expr(id) else {
                return None;
            };
            Some((id, entry.ir.list(fields).next()?.value))
        })
        .unwrap();
    entry.ready.expr_types[literal] = array;
    entry
        .ready
        .initializers
        .push((literal, smallvec::smallvec![(smallvec::smallvec![0], item)]));
    facts.bodies = vec![entry];
    // Whole-array return forces the certifier to prove even the omitted tail is initialized.
    certified(&pool, &facts);
}
