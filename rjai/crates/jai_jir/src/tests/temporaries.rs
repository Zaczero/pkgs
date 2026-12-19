//! Dynamic reservation identity, suspension, backing lifetime and layout.

use jai_semantic_model::PrimitiveType;

use super::*;

fn fixture() -> (FunctionBuilder, TypeInterner, BlockId, ValueId, TypeId) {
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(0), ExecutableSignature {
        parameters: vec![int],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let count = builder
        .add_block_parameter(entry, int, ValueClass::Runtime)
        .unwrap();
    (builder, types, entry, count, pointer)
}

fn end(builder: &mut FunctionBuilder, block: BlockId) {
    builder
        .set_terminator(block, Terminator::Return { values: vec![] }, None)
        .unwrap();
}

fn rejects(builder: FunctionBuilder, expected: VerifyDominanceReason) {
    let errors = builder.finish().unwrap_err();
    assert!(
        errors.iter().any(|e| matches!(e.kind,
            VerifyErrorKind::ValueDominance { reason, .. } if reason == expected)),
        "{errors:?}"
    );
}

#[test]
fn nested_reservations_survive_resume_and_release_per_iteration() {
    let (mut b, mut types, entry, count, ptr) = fixture();
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let outer = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    let body = b.create_block();
    let resume = b.create_block();
    let exit = b.create_block();
    let alias = b
        .add_block_parameter(body, ptr, ValueClass::Runtime)
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Branch {
            target: body,
            arguments: vec![outer],
        },
        None,
    )
    .unwrap();
    let inner = b.append_acquire_temporary(body, ptr, count, None).unwrap();
    b.set_terminator(
        body,
        Terminator::Suspend {
            dependency: "test".into(),
            resume,
            resume_arguments: vec![],
        },
        None,
    )
    .unwrap();
    b.append_release_temporary(resume, inner, None).unwrap();
    let condition = b
        .append_compare(resume, boolean, alias, outer, CompareOp::Equal, None)
        .unwrap();
    b.set_terminator(
        resume,
        Terminator::ConditionalBranch {
            condition,
            then_target: body,
            then_arguments: vec![alias],
            else_target: exit,
            else_arguments: vec![],
        },
        None,
    )
    .unwrap();
    b.append_release_temporary(exit, outer, None).unwrap();
    end(&mut b, exit);
    let f = b.finish().unwrap();
    f.verify_with_types(&types).unwrap();
    f.verify_initialization().unwrap();
    assert!(f.effects.contains(Effect::Allocate));
    assert!(f.effects.contains(Effect::WriteMemory));
    let (roots, _) = crate::demand::emitted_body_layout_roots(&f, |id| {
        types.get(id).cloned().map(std::sync::Arc::new)
    })
    .unwrap();
    assert!(roots.contains(&types.find(&Type::Primitive(PrimitiveType::U8)).unwrap()));
    assert_eq!(
        f.blocks[body.0 as usize].instructions.len(),
        1,
        "not hoisted to entry"
    );
}

#[test]
fn rejects_unbalanced_backedge_even_without_a_return() {
    let (mut b, _, entry, count, ptr) = fixture();
    let body = b.create_block();
    let repeat = Terminator::Branch {
        target: body,
        arguments: vec![],
    };
    b.set_terminator(entry, repeat.clone(), None).unwrap();
    b.append_acquire_temporary(body, ptr, count, None).unwrap();
    b.set_terminator(body, repeat, None).unwrap();
    rejects(b, VerifyDominanceReason::TemporaryJoinMismatch);
}

#[test]
fn equal_depth_is_not_equal_ownership_at_join() {
    let (mut b, mut types, entry, count, ptr) = fixture();
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let condition = b
        .append_compare(entry, boolean, count, count, CompareOp::Equal, None)
        .unwrap();
    let left = b.create_block();
    let right = b.create_block();
    let join = b.create_block();
    b.set_terminator(
        entry,
        Terminator::ConditionalBranch {
            condition,
            then_target: left,
            then_arguments: vec![],
            else_target: right,
            else_arguments: vec![],
        },
        None,
    )
    .unwrap();
    for arm in [left, right] {
        b.append_acquire_temporary(arm, ptr, count, None).unwrap();
        b.set_terminator(
            arm,
            Terminator::Branch {
                target: join,
                arguments: vec![],
            },
            None,
        )
        .unwrap();
    }
    b.set_terminator(join, Terminator::Unreachable, None)
        .unwrap();
    rejects(b, VerifyDominanceReason::TemporaryJoinMismatch);
}

#[test]
fn release_requires_exact_innermost_acquisition() {
    let (mut b, _, entry, count, ptr) = fixture();
    let outer = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_release_temporary(entry, outer, None).unwrap();
    end(&mut b, entry);
    rejects(b, VerifyDominanceReason::NotInnermostTemporary);
}

#[test]
fn retaining_consumes_only_the_innermost_token() {
    let (mut b, _, entry, count, ptr) = fixture();
    let outer = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_retain_temporary(entry, outer, StorageScopeId(1), None)
        .unwrap();
    end(&mut b, entry);
    rejects(b, VerifyDominanceReason::NotInnermostTemporary);

    let (mut b, _, entry, count, ptr) = fixture();
    let pack = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_retain_temporary(entry, pack, StorageScopeId(1), None)
        .unwrap();
    b.append_release_temporary(entry, pack, None).unwrap();
    end(&mut b, entry);
    rejects(b, VerifyDominanceReason::NotInnermostTemporary);
}

#[test]
fn outstanding_acquisition_cannot_return() {
    let (mut b, _, entry, count, ptr) = fixture();
    b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    end(&mut b, entry);
    rejects(b, VerifyDominanceReason::UnreleasedTemporary);
}

#[test]
fn masked_address_cannot_outlive_storage() {
    let (mut b, mut types, entry, count, ptr) = fixture();
    let word = types.intern(Type::Primitive(PrimitiveType::U64));
    let bits = b
        .append_cast(entry, word, count, CastKind::Explicit, None)
        .unwrap();
    let address = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    let masked = b
        .append_pointer_mask(entry, ptr, address, bits, None)
        .unwrap();
    b.append_release_temporary(entry, address, None).unwrap();
    b.append_pointer_mask(entry, ptr, masked, bits, None)
        .unwrap();
    end(&mut b, entry);
    rejects(b, VerifyDominanceReason::ExpiredTemporary);
}

#[test]
fn forwarded_address_cannot_release_or_outlive_storage() {
    for release_alias in [false, true] {
        let (mut b, types, entry, count, ptr) = fixture();
        let byte = types.find(&Type::Primitive(PrimitiveType::U8)).unwrap();
        let address = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
        let resume = b.create_block();
        let alias = b
            .add_block_parameter(resume, ptr, ValueClass::Runtime)
            .unwrap();
        b.set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "test".into(),
                resume,
                resume_arguments: vec![address],
            },
            None,
        )
        .unwrap();
        let alias = b
            .append_cast(resume, ptr, alias, CastKind::Explicit, None)
            .unwrap();
        let offset = b
            .append_pointer_offset(resume, ptr, alias, count, false, None)
            .unwrap();
        let place = b
            .append_project_dereference(resume, offset, byte, 1, None)
            .unwrap();
        b.append_release_temporary(resume, if release_alias { alias } else { address }, None)
            .unwrap();
        b.append_load(resume, place, None).unwrap();
        end(&mut b, resume);
        rejects(
            b,
            if release_alias {
                VerifyDominanceReason::NotInnermostTemporary
            } else {
                VerifyDominanceReason::ExpiredTemporary
            },
        );
    }
}

#[test]
fn acquisition_requires_s64_count_and_typed_data_pointer() {
    let (mut b, types, entry, count, ptr) = fixture();
    let int = b.value_type(count).unwrap();
    let outer = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    let bad = b.append_acquire_temporary(entry, int, outer, None).unwrap();
    b.append_release_temporary(entry, bad, None).unwrap();
    b.append_release_temporary(entry, outer, None).unwrap();
    end(&mut b, entry);
    let errors = b.finish().unwrap().verify_with_types(&types).unwrap_err();
    for expected in ["temporary element count", "temporary typed pointer"] {
        assert!(
            errors.iter().any(|e| matches!(e.kind,
                VerifyErrorKind::TypeMismatch { label, .. } if label == expected)),
            "{errors:?}"
        );
    }
}

#[test]
fn expired_pointer_on_an_unused_edge_parameter_is_still_a_use() {
    let (mut b, _, entry, count, ptr) = fixture();
    let address = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_release_temporary(entry, address, None).unwrap();
    let next = b.create_block();
    b.add_block_parameter(next, ptr, ValueClass::Runtime)
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Branch {
            target: next,
            arguments: vec![address],
        },
        None,
    )
    .unwrap();
    end(&mut b, next);
    rejects(b, VerifyDominanceReason::ExpiredTemporary);
}

#[test]
fn scoped_storage_is_independent_of_temporary_nesting() {
    let (mut b, types, entry, count, ptr) = fixture();
    let (first, second) = (StorageScopeId(1), StorageScopeId(2));
    b.append_acquire_scoped(entry, ptr, first, None).unwrap();
    let pack = b.append_acquire_temporary(entry, ptr, count, None).unwrap();
    b.append_acquire_scoped(entry, ptr, second, None).unwrap();
    b.append_acquire_scoped(entry, ptr, first, None).unwrap();
    b.append_release_scope(entry, first, None).unwrap();
    b.append_release_temporary(entry, pack, None).unwrap();
    b.append_release_scope(entry, first, None).unwrap();
    b.append_acquire_scoped(entry, ptr, first, None).unwrap();
    b.append_release_scope(entry, second, None).unwrap();
    end(&mut b, entry);
    let f = b.finish().unwrap();
    f.verify_with_types(&types).unwrap();
    f.verify_initialization().unwrap();
}

#[test]
fn promotion_requires_distinct_groups_even_in_imported_ir() {
    let (mut b, _, entry, ..) = fixture();
    let scope = StorageScopeId(1);
    assert_eq!(
        b.append_promote_scope(entry, scope, scope, None),
        Err(BuildError::SameStorageScope)
    );
    b.append_promote_scope(entry, scope, StorageScopeId(2), None)
        .unwrap();
    end(&mut b, entry);
    let mut f = b.finish().unwrap();
    assert!(f.effects.contains(Effect::WriteMemory));
    f.instructions[0].kind = InstructionKind::PromoteScope {
        from: scope,
        to: scope,
    };
    assert!(f.verify().unwrap_err().iter().any(|e| matches!(
        e.kind,
        VerifyErrorKind::CountMismatch {
            expected: 2,
            actual: 1,
            ..
        }
    )));
}

#[test]
fn scoped_storage_requires_a_typed_pointer() {
    let (mut b, mut types, entry, count, _) = fixture();
    let raw = types.intern(Type::Pointer {
        pointee: b.value_type(count).unwrap(),
        typed: false,
    });
    b.append_acquire_scoped(entry, raw, StorageScopeId(0), None)
        .unwrap();
    end(&mut b, entry);
    let errors = b.finish().unwrap().verify_with_types(&types).unwrap_err();
    assert!(
        errors
            .iter()
            .any(|e| matches!(e.kind, VerifyErrorKind::TypeMismatch {
                label: "scoped typed pointer",
                ..
            })),
        "{errors:?}"
    );
}

#[test]
fn scoped_storage_demands_layout_even_if_the_pointer_is_unused() {
    let (mut b, types, entry, _, ptr) = fixture();
    b.append_acquire_scoped(entry, ptr, StorageScopeId(0), None)
        .unwrap();
    end(&mut b, entry);
    let f = b.finish().unwrap();
    assert!(f.effects.contains(Effect::Allocate));
    assert!(f.effects.contains(Effect::WriteMemory));
    let (roots, _) = crate::demand::emitted_body_layout_roots(&f, |id| {
        types.get(id).cloned().map(std::sync::Arc::new)
    })
    .unwrap();
    assert!(roots.contains(&types.find(&Type::Primitive(PrimitiveType::U8)).unwrap()));
}
