//! Public-path witnesses for concurrency, nominal recursion and cold payloads.

use jai_base::{FileId, TextRange};
use jai_core::SymId;
use jai_intern::{
    AggregateConst, ApplicationKind, CodeId, ConstId, ConstView, DefId, FieldLayoutInput,
    InferredBinder, InternPool, LayoutError, ModuleKey, NominalDecl, NominalKind, PolyArg,
    ProcFlags, ProcId, ProcSig, StructLayout, TargetLayoutSpec, TypeId, TypeView, Varargs,
};

#[test]
fn eight_workers_intern_overlapping_types_and_constants() {
    use std::sync::Barrier;
    use std::thread;

    const COUNT: usize = 8192;
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let barrier = Barrier::new(8);
    let all = thread::scope(|scope| {
        let threads: [_; 8] = std::array::from_fn(|worker| {
            let pool = &pool;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut ids = vec![(TypeId::ERROR, ConstId::ERROR); COUNT];
                barrier.wait();
                for offset in 0..COUNT {
                    let index = (offset + 517 * worker) % COUNT;
                    let view = TypeView::FixedArray {
                        elem: TypeId::U8,
                        len: index as u64,
                    };
                    let constant = ConstView::I64(index as i64 + 2);
                    let ty = pool.intern_type(view);
                    let value = pool.intern_const(constant);
                    assert_eq!(pool.type_view(ty), view);
                    assert_eq!(pool.const_view(value), constant);
                    ids[index] = (ty, value);
                }
                ids
            })
        });
        threads.map(|thread| thread.join().unwrap())
    });
    for result in &all[1..] {
        assert_eq!(result, &all[0]);
    }
    let mut type_ids: Vec<_> = all[0].iter().map(|(ty, _)| ty.index()).collect();
    let mut const_ids: Vec<_> = all[0].iter().map(|(_, value)| value.index()).collect();
    for ids in [&mut type_ids, &mut const_ids] {
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), COUNT);
        assert!(ids[COUNT - 1] < TypeId::FIRST_DYNAMIC as usize + (COUNT * 110 / 100));
    }
}

#[test]
fn nominal_identity_breaks_pointer_cycle_and_layout_is_published_once() {
    let pool = InternPool::new(TargetLayoutSpec::linux_aarch64());
    let node = NominalDecl {
        kind: NominalKind::Struct,
        name: SymId::intern("Node"),
        file: FileId(3),
        range: TextRange::new(20, 72),
        parent: None,
        template: None,
    };
    let id = pool.register_nominal(node);
    let ty = pool.nominal(id).ty;
    assert_eq!(pool.type_view(ty), TypeView::Nominal(id));
    assert_eq!(pool.intern_type(TypeView::Nominal(id)), ty);
    assert_ne!(pool.nominal(pool.register_nominal(node)).ty, ty);
    let reference = pool.intern_type(TypeView::Pointer { pointee: ty });
    let pointer = pool.layout(pool.layout_for(reference).unwrap()).unwrap();
    assert_eq!(pointer.as_field(), FieldLayoutInput::new(8, 8));
    let nodes = pool.intern_type(TypeView::FixedArray { elem: ty, len: 5 });
    assert_eq!(pool.layout_for(nodes), Err(LayoutError::NotReady(ty)));
    let shape =
        StructLayout::structure(&[FieldLayoutInput::new(1, 1), pointer.as_field()]).unwrap();
    let id = pool.publish_nominal_layout(ty, shape.clone()).unwrap();
    assert_eq!(pool.publish_nominal_layout(ty, shape).unwrap(), id);
    assert_eq!(
        pool.publish_nominal_layout(ty, StructLayout::structure(&[]).unwrap()),
        Err(LayoutError::ConflictingLayout(ty))
    );
    assert_eq!(pool.layout(id).unwrap().field_offsets.as_slice(), [0, 8]);
    let array = pool.layout_for(nodes).unwrap();
    assert_eq!(pool.cached_layout(nodes), Some(array));
    assert_eq!(
        pool.layout(array).unwrap().as_field(),
        FieldLayoutInput::new(80, 8)
    );
    assert_eq!(pool.display_type(reference).to_string(), "*Node");
}

#[test]
fn structural_and_cold_values_round_trip_and_format_by_content() {
    let pool = InternPool::new(TargetLayoutSpec::wasm64());
    let view = TypeView::FixedArray {
        elem: TypeId::U8,
        len: u64::from(u32::MAX) + 2,
    };
    let ty = pool.intern_type(view);
    assert_eq!(pool.type_view(ty), view);
    assert_eq!(pool.intern_type(view), ty);
    assert_eq!(
        pool.layout(pool.layout_for(ty).unwrap()).unwrap().size,
        4_294_967_297
    );

    let signature = ProcSig {
        params: [TypeId::S32].into_iter().collect(),
        returns: [TypeId::STRING].into_iter().collect(),
        flags: ProcFlags::C_CALL,
        varargs: Varargs::C,
        required_results: 0,
    };
    let sig = pool.intern_proc_sig(&signature);
    assert_eq!(pool.intern_proc_sig(&signature), sig);
    assert_eq!(pool.proc_sig(sig), &signature);
    let procedure = pool.intern_type(TypeView::Procedure(sig));
    assert_eq!(
        pool.display_type(procedure).to_string(),
        "(s32, ...) -> string #c_call"
    );

    let bytes = [0xFF, 0x00, 0x41];
    let bytes_id = pool.intern_const(ConstView::Bytes(&bytes));
    let copied_bytes = Vec::from(bytes);
    assert_eq!(pool.intern_const(ConstView::Bytes(&copied_bytes)), bytes_id);
    assert_eq!(pool.const_view(bytes_id), ConstView::Bytes(&bytes));
    let aggregate = AggregateConst {
        ty: TypeId::ANY,
        elements: [ConstId::TRUE, bytes_id].into(),
    };
    let aggregate_id = pool.intern_const(ConstView::Aggregate(&aggregate));
    assert_eq!(
        pool.intern_const(ConstView::Aggregate(&aggregate)),
        aggregate_id
    );
    assert_eq!(
        pool.const_view(aggregate_id),
        ConstView::Aggregate(&aggregate)
    );
    assert_eq!(
        pool.display_const(aggregate_id).to_string(),
        "Any.{true, bytes(0xff0041)}"
    );

    let args = [PolyArg::Type(procedure), PolyArg::Const(aggregate_id)];
    let id = pool.intern_poly_args(&args);
    assert_eq!(pool.intern_poly_args(&args), id);
    assert_eq!(pool.poly_args(id), args);
    let key = ModuleKey {
        entry: FileId(7),
        args: Some(id),
    };
    let module = pool.intern_module_key(key);
    assert_eq!(pool.intern_module_key(key), module);
    assert_eq!(pool.module_key(module), key);
    let empty = pool.intern_poly_args(&[]);
    assert_eq!(
        pool.intern_module_key(ModuleKey { args: None, ..key }),
        pool.intern_module_key(ModuleKey {
            args: Some(empty),
            ..key
        })
    );
}

#[test]
fn hook_input_identity_preserves_unbound_type_positions() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let known = Some(PolyArg::Type(TypeId::U8));
    let inputs = [known, None];
    let id = pool.intern_modify_inputs(&inputs);
    assert_eq!(pool.intern_modify_inputs(&inputs), id);
    assert_eq!(pool.modify_inputs(id), inputs);
    assert_ne!(pool.intern_modify_inputs(&[None, known]), id);
    assert_ne!(pool.intern_modify_inputs(&[known, known]), id);
}

#[test]
fn distinct_and_isa_aliases_keep_identity_and_reuse_underlying_layout() {
    use jai_intern::VariantFlags;

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let payload = pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name: SymId::intern("Payload"),
        file: FileId(3),
        range: TextRange::new(0, 20),
        parent: None,
        template: None,
    });
    let underlying = pool.nominal(payload).ty;
    let alias = NominalDecl {
        kind: NominalKind::DistinctAlias,
        name: SymId::intern("Alias"),
        file: FileId(3),
        range: TextRange::new(21, 33),
        parent: Some(payload),
        template: None,
    };
    let distinct = pool.register_variant(alias, underlying, VariantFlags::DISTINCT);
    let isa = pool.register_variant(alias, underlying, VariantFlags::ISA);
    let distinct_ty = pool.nominal(distinct).ty;
    let isa_ty = pool.nominal(isa).ty;
    assert_ne!(distinct_ty, isa_ty);
    for (nominal, ty, flags) in [
        (distinct, distinct_ty, VariantFlags::DISTINCT),
        (isa, isa_ty, VariantFlags::ISA),
    ] {
        let view = TypeView::Variant {
            nominal,
            underlying,
            flags,
        };
        assert_eq!(pool.type_view(ty), view);
        assert_eq!(pool.intern_type(view), ty);
        assert_eq!(pool.layout_for(ty), Err(LayoutError::NotReady(underlying)));
        assert_eq!(pool.display_type(ty).to_string(), "Payload.Alias");
    }
    let shape =
        StructLayout::structure(&[FieldLayoutInput::new(1, 1), FieldLayoutInput::new(8, 8)])
            .unwrap();
    pool.publish_nominal_layout(underlying, shape.clone())
        .unwrap();
    assert_eq!(
        pool.layout(pool.layout_for(distinct_ty).unwrap()),
        Some(&shape)
    );
    assert_eq!(pool.layout(pool.layout_for(isa_ty).unwrap()), Some(&shape));
}

#[test]
fn callable_constants_preserve_slot_kind_and_revision() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    for slot in [0, u32::MAX - 1] {
        let proc = ProcId::from_u32(slot);
        let views = [
            ConstView::Proc(proc),
            ConstView::ForeignProc(DefId::from_u32(slot)),
            ConstView::RetainedProc { proc, revision: 0 },
            ConstView::RetainedProc {
                proc,
                revision: u16::MAX,
            },
        ];
        let ids = views.map(|view| pool.intern_const(view));
        for (index, id) in ids.into_iter().enumerate() {
            assert_eq!(pool.const_view(id), views[index]);
            assert!(!ids[..index].contains(&id));
        }
    }
}

#[test]
fn workspace_code_interns_by_handle_and_constant_kind() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let view = ConstView::Code(CodeId::from_u32(7));
    let code = pool.intern_const(view);
    assert_eq!(pool.const_view(code), view);
    assert_eq!(code, pool.intern_const(view));
    let other = ConstView::Code(CodeId::from_u32(8));
    let proc = ConstView::Proc(ProcId::from_u32(7));
    assert_ne!(code, pool.intern_const(other));
    assert_ne!(code, pool.intern_const(proc));
    assert_ne!(code, pool.intern_const(ConstView::U64(7)));
    assert_eq!(pool.display_const(code).to_string(), "<code 7>");
}

#[test]
fn polymorphic_application_and_concrete_nominal_share_template_provenance() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let capacity = pool.intern_const(ConstView::I64(16));
    let normalized = [PolyArg::Type(TypeId::STRING), PolyArg::Const(capacity)];
    let args = pool.intern_poly_args(&normalized);
    assert_eq!(pool.poly_args(args), normalized);
    assert_eq!(args, pool.intern_poly_args(&normalized));
    let reversed = pool.intern_poly_args(&[normalized[1], normalized[0]]);
    assert_ne!(args, reversed);

    // The declaration word is a workspace slot, not a TypeId's narrowed domain.
    let def = pool.intern_template(u32::MAX, &[]);
    assert_eq!(pool.template(def).def, u32::MAX);
    let application = TypeView::PolyApplication {
        kind: ApplicationKind::Structural,
        def,
        args,
    };
    let pattern = pool.intern_type(application);
    assert_eq!(pool.type_view(pattern), application);
    assert_eq!(pattern, pool.intern_type(application));
    for kind in [ApplicationKind::Bare, ApplicationKind::Computed] {
        let other = TypeView::PolyApplication { kind, def, args };
        let id = pool.intern_type(other);
        assert_ne!(id, pattern);
        assert_eq!(pool.type_view(id), other);
    }
    assert_ne!(
        pattern,
        pool.intern_type(TypeView::PolyApplication {
            kind: ApplicationKind::Structural,
            def: pool.intern_template(u32::MAX - 1, &[]),
            args
        })
    );
    assert_ne!(
        pattern,
        pool.intern_type(TypeView::PolyApplication {
            kind: ApplicationKind::Structural,
            def,
            args: reversed
        })
    );
    assert_eq!(pool.layout_for(pattern), Err(LayoutError::NoStorage));

    let owner = NominalDecl {
        kind: NominalKind::Struct,
        name: SymId::intern("Bucket_Array"),
        file: FileId(12),
        range: TextRange::new(0, 40),
        parent: None,
        template: Some((def, args)),
    };
    let first = pool.register_nominal(owner);
    let second = pool.register_nominal(owner);
    assert_ne!(first, second);
    assert_eq!(pool.nominal(first).template, Some((def, args)));
    assert_eq!(
        pool.type_view(pool.nominal(first).ty),
        TypeView::Nominal(first)
    );
    assert_ne!(pool.nominal(first).ty, pattern);
    assert!(
        pool.nominal(jai_intern::NominalId::CONTEXT_BASE)
            .template
            .is_none()
    );
}

#[test]
fn inferred_types_qualify_values_without_adding_arguments() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let value = pool.intern_const(ConstView::I64(18));
    let binder = InferredBinder {
        name: SymId::intern("S"),
        owner: 0,
        direct: true,
    };
    let def = pool.intern_template(1, &[binder]);
    assert_eq!(pool.intern_template(1, &[binder]), def);
    let plain = pool.intern_template(1, &[]);
    assert_ne!(def, plain);
    let empty = pool.intern_poly_args(&[]);
    assert_eq!(pool.display_arguments(def, empty).to_string(), "()");
    for (ty, expected) in [(TypeId::S16, "s16"), (TypeId::S64, "s64")] {
        let args = pool.intern_poly_args(&[PolyArg::Const(value), PolyArg::Type(ty)]);
        let instance = pool.register_nominal(NominalDecl {
            kind: NominalKind::Struct,
            name: SymId::intern("Stamp"),
            file: FileId(12),
            range: TextRange::new(0, 40),
            parent: None,
            template: Some((def, args)),
        });
        let open = pool.intern_type(TypeView::PolyApplication {
            kind: ApplicationKind::Structural,
            def,
            args,
        });
        let label = format!("(cast({expected}) 18)");
        assert_eq!(
            pool.display_type(pool.nominal(instance).ty).to_string(),
            format!("Stamp{label}")
        );
        assert_eq!(
            pool.display_type(open).to_string(),
            format!("<template 1>{label}")
        );
        assert_eq!(pool.display_arguments(def, args).to_string(), label);
        assert_eq!(
            pool.display_arguments(plain, args).to_string(),
            format!("(18, {expected})")
        );
    }
    let def = pool.intern_template(3, &[
        InferredBinder {
            name: SymId::intern("A"),
            owner: 0,
            direct: false,
        },
        InferredBinder {
            name: SymId::intern("B"),
            owner: 0,
            direct: false,
        },
        InferredBinder { owner: 1, ..binder },
    ]);
    let callback = pool.intern_const(ConstView::Proc(ProcId::from_u32(7)));
    let args = pool.intern_poly_args(&[
        PolyArg::Const(callback),
        PolyArg::Const(value),
        PolyArg::Type(TypeId::U8),
        PolyArg::Type(TypeId::S16),
        PolyArg::Type(TypeId::S64),
    ]);
    assert_eq!(
        pool.display_arguments(def, args).to_string(),
        "(<procedure 7>, cast(s64) 18)"
    );
}
