//! Witnesses for checked casts and value-producing initialization.

use jai_jir::Projection;
use jai_semantic_model::{ConstantValue, PrimitiveType, Type};

use super::*;

#[test]
fn casts_keep_backing_widths_and_c_string_storage() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br#"
        entry :: (tag: Wire_Enum) -> s64, *void, *u8, *u8 {
            return cast(s64) tag, cast(*void) 1, cast(*u8) "abc", cast(*u8) "";
        }
    "#,
    );
    facts.node = message_field_enum(&pool, "Wire_Enum");
    let byte_pointer = pool.intern_type(TypeView::Pointer {
        pointee: TypeId::U8,
    });
    let mut entry = body(&pool, &file, "entry", 0, &[
        TypeId::S64,
        TypeId::PTR_VOID,
        byte_pointer,
        byte_pointer,
    ]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![facts.node.ty],
        ..pool.proc_sig(entry.signature).clone()
    });
    let tag = SymId::intern("tag");
    let slot = entry.ready.locals.push(LocalInfo {
        parameter: Some(jai_check::FormalId::from_u32(0)),
        ..local(tag, facts.node.ty)
    });
    bind(&mut entry, tag, facts.node.ty, Binding::Local(slot));
    for id in entry.ir.expr_ids() {
        let ExprView::Cast { value, .. } = entry.ir.expr(id) else {
            continue;
        };
        let (kind, to) = match entry.ir.expr(value) {
            ExprView::Ident { .. } => (Conversion::NumericChecked, TypeId::S64),
            ExprView::Literal {
                kind: LiteralKind::Number(_),
                ..
            } => (Conversion::IntToPointer, TypeId::PTR_VOID),
            ExprView::Literal {
                kind: LiteralKind::String,
                token,
            } => {
                let raw = entry.ir.literal_bytes(token);
                entry.ready.expr_types[value] = TypeId::STRING;
                let backing = pool.intern_const(ConstView::Bytes(&raw[1..raw.len() - 1]));
                entry.ready.values.push((value, backing));
                let pointer =
                    pool.intern_const(ConstView::CString(&jai_intern::consts::CStringLiteral {
                        backing,
                        owner: jai_intern::consts::ViewOwner::Expression {
                            scope: 0,
                            fragment: 0,
                            expression: value.to_u32(),
                        },
                    }));
                (Conversion::StaticLiteral(pointer), byte_pointer)
            },
            other => panic!("unexpected cast operand: {other:?}"),
        };
        entry.ready.expr_types[id] = to;
        entry.ready.conversions.push((id, ConversionPlan {
            kind,
            ..ConversionPlan::identity(to)
        }));
    }
    facts.bodies = vec![entry];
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
    let (data, _) = remap.global_data().unwrap();
    let storage = data.storage_index().unwrap();
    let f = function(&program);
    let image = program.image();
    let casts: Vec<_> = f
        .instructions
        .iter()
        .filter(|inst| matches!(inst.kind, InstructionKind::Cast { .. }))
        .collect();
    let [widened, pointer] = casts.as_slice() else {
        panic!("expected a numeric enum cast and an address cast")
    };
    let InstructionKind::Cast {
        kind: CastKind::Explicit,
        value,
        to,
    } = widened.kind
    else {
        panic!("the enum cast must preserve the authored bounds policy")
    };
    let Some(Type::Aggregate { definition, .. }) = image.get_type(f.values[value.0 as usize].ty)
    else {
        panic!("expected the nominal enum operand")
    };
    let repr = image
        .get_aggregate(*definition)
        .unwrap()
        .underlying
        .unwrap();
    assert_eq!(
        image.get_type(repr),
        Some(&Type::Primitive(PrimitiveType::U8))
    );
    assert_eq!(
        image.get_type(to),
        Some(&Type::Primitive(PrimitiveType::S64))
    );
    assert!(
        matches!(pointer.kind, InstructionKind::Cast { kind: CastKind::Pointer, value, .. }
        if image.get_type(f.values[value.0 as usize].ty) == Some(&Type::Primitive(PrimitiveType::S64)))
    );
    let bytes: Vec<_> = f
        .instructions
        .iter()
        .filter_map(|inst| {
            let InstructionKind::Constant { constant } = inst.kind else {
                return None;
            };
            let ConstantValue::DataPointer { target, addend } = image.get_constant(constant)?
            else {
                return None;
            };
            assert_eq!(addend.checked_to_i64(), Some(0));
            let root = storage.root_allocation(target).unwrap();
            Some(&data.bytes[root.offset as usize..(root.offset + root.size) as usize])
        })
        .collect();
    assert_eq!(bytes, [b"abc\0".as_slice(), b"\0".as_slice()]);
}

#[test]
fn block_yields_its_final_value_before_its_defer_runs() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        entry :: (value: s64, take: bool) -> s64 {
            return ifx take then { defer { value = 9; } value = 3; value; } else 4;
        }
    ",
    );
    let mut entry = body(&pool, &file, "entry", 0, &[TypeId::S64]);
    entry.signature = pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::S64, TypeId::BOOL],
        ..pool.proc_sig(entry.signature).clone()
    });
    for (position, name, ty) in [(0, "value", TypeId::S64), (1, "take", TypeId::BOOL)] {
        let name = SymId::intern(name);
        let slot = entry.ready.locals.push(LocalInfo {
            parameter: Some(jai_check::FormalId::from_u32(position)),
            ..local(name, ty)
        });
        bind(&mut entry, name, ty, Binding::Local(slot));
    }
    for id in entry.ir.expr_ids() {
        if matches!(entry.ir.expr(id), ExprView::If(_) | ExprView::Block { .. }) {
            entry.ready.expr_types[id] = TypeId::S64;
        }
    }
    facts.bodies = vec![entry];
    let program = certified(&pool, &facts);
    let f = function(&program);
    let Some(Terminator::ConditionalBranch { then_target, .. }) = &f.blocks[0].terminator else {
        panic!("expected conditional block")
    };
    let yes = &f.blocks[then_target.0 as usize];
    let Some(Terminator::Branch { arguments, .. }) = &yes.terminator else {
        panic!("expected a yielded value")
    };
    let ops: Vec<_> = yes
        .instructions
        .iter()
        .map(|id| &f.instructions[id.0 as usize])
        .filter(|i| {
            matches!(
                i.kind,
                InstructionKind::Store { .. } | InstructionKind::Load { .. }
            )
        })
        .collect();
    let [prefix, tail, cleanup] = ops.as_slice() else {
        panic!("expected prefix write, tail read, and deferred write")
    };
    assert!(matches!((&prefix.kind, &tail.kind, &cleanup.kind),
        (InstructionKind::Store { place: a, .. }, InstructionKind::Load { place: b }, InstructionKind::Store { place: c, .. }) if a == b && b == c));
    assert_eq!(arguments.as_slice(), tail.results.as_slice());
}

#[test]
fn descriptor_literals_default_storage_then_set_checked_fields_in_written_order() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, file) = authored(
        &pool,
        br"
        compact :: (p: *u8) { return .{data = p, count = 2}; }
        dynamic :: (p: *u8, a: Allocator) {
            return .{allocated = 8, data = p, allocator = a, count = 2};
        }
    ",
    );
    let allocator = reflection_record(&pool, "Allocator", &[
        ("proc", TypeId::PTR_VOID),
        ("data", TypeId::PTR_VOID),
    ]);
    let allocator_ty = allocator.ty;
    facts
        .abi
        .push((AbiType::Descriptor("Allocator"), allocator));
    let pointer = pool.intern_type(TypeView::Pointer {
        pointee: TypeId::U8,
    });
    let slice = pool.intern_type(TypeView::Slice { elem: TypeId::U8 });
    let array = pool.intern_type(TypeView::DynArray { elem: TypeId::U8 });
    for (name, ty, params, names) in [
        (
            "compact",
            TypeId::STRING,
            &[pointer][..],
            &["data", "count"][..],
        ),
        ("compact", slice, &[pointer][..], &["data", "count"][..]),
        (
            "dynamic",
            array,
            &[pointer, allocator_ty][..],
            &["allocated", "data", "allocator", "count"][..],
        ),
    ] {
        let mut entry = body(&pool, &file, name, 0, &[ty]);
        entry.signature = pool.intern_proc_sig(&ProcSig {
            params: params.iter().copied().collect(),
            ..pool.proc_sig(entry.signature).clone()
        });
        for (position, (&ty, name)) in params.iter().zip(["p", "a"]).enumerate() {
            let name = SymId::intern(name);
            let slot = entry.ready.locals.push(LocalInfo {
                parameter: Some(jai_check::FormalId::from_u32(position as u32)),
                ..local(name, ty)
            });
            bind(&mut entry, name, ty, Binding::Local(slot));
        }
        let (id, fields) = entry
            .ir
            .expr_ids()
            .find_map(|id| match entry.ir.expr(id) {
                ExprView::Aggregate { fields, .. } => Some((id, fields)),
                _ => None,
            })
            .unwrap();
        entry.ready.expr_types[id] = ty;
        entry.ready.initializers.push((
            id,
            entry
                .ir
                .list(fields)
                .map(|field| {
                    let index = match field.name.unwrap().as_str() {
                        "count" => 0,
                        "data" => 1,
                        "allocated" => 2,
                        "allocator" => 3,
                        other => panic!("unexpected initializer {other}"),
                    };
                    (smallvec::smallvec![index], field.value)
                })
                .collect(),
        ));
        facts.bodies = vec![entry];
        let program = certified(&pool, &facts);
        let f = function(&program);
        let projections: Vec<_> = f
            .instructions
            .iter()
            .filter_map(|inst| match inst.kind {
                InstructionKind::ProjectMember { result, base } => {
                    let [Projection::Member { field, .. }] =
                        f.places[result.0 as usize].projections.as_slice()
                    else {
                        panic!("expected descriptor field")
                    };
                    Some((field.as_ref(), base, inst.id))
                },
                _ => None,
            })
            .collect();
        assert_eq!(
            projections.iter().map(|row| row.0).collect::<Vec<_>>(),
            names
        );
        let (_, slot, first) = projections[0];
        assert!(f.instructions[..first.0 as usize].iter().any(
            |inst| matches!(inst.kind, InstructionKind::Store { place, .. } if place == slot)
        ));
        let Some(Terminator::Return { values }) = &f.blocks[0].terminator else {
            panic!("expected completed descriptor")
        };
        assert!(
            f.instructions
                .iter()
                .any(|inst| inst.results.contains(&values[0])
                    && matches!(inst.kind, InstructionKind::Load { place } if place == slot))
        );
    }
}
