use super::*;

#[test]
fn metadata_owner_debug_hides_process_local_identity() {
    assert_eq!(
        format!("{:?}", MetadataOwnerId(1)),
        "MetadataOwnerId(<opaque>)"
    );
    assert_eq!(
        format!("{:?}", MetadataOwnerId(u64::MAX)),
        "MetadataOwnerId(<opaque>)"
    );
}

#[test]
fn stable_constant_fingerprints_are_independent_of_interner_history() {
    let mut first = ConstantInterner::new();
    let (first_id, first_diagnostics) = parse_constant(b"0x400", &mut first);
    let first_types = TypeInterner::new();
    let mut second = ConstantInterner::new();
    second.intern(ConstantValue::Bool(true));
    let (second_id, second_diagnostics) = parse_constant(b"1_024", &mut second);
    let second_types = TypeInterner::new();
    assert!(first_diagnostics.is_empty() && second_diagnostics.is_empty());
    assert_eq!(
        first.stable_fingerprint(first_id, &first_types),
        second.stable_fingerprint(second_id, &second_types)
    );
}

#[test]
fn stable_fingerprints_reject_session_bound_constant_values() {
    let mut constants = ConstantInterner::new();
    let types = TypeInterner::new();
    let reflection = constants.intern(ConstantValue::TypeInfo {
        owner: MetadataOwnerId(9),
        id: crate::TypeInfoId::Interned(9),
    });
    assert!(constants.stable_fingerprint(reflection, &types).is_none());
}

#[test]
fn stable_procedure_constant_fingerprints_include_aggregate_signature_types() {
    let make_fingerprint = |source_identity: [u8; 32], shift_ids: bool| {
        let mut types = TypeInterner::new();
        let mut aggregates = crate::AggregateStore::new();
        if shift_ids {
            types.intern(crate::Type::Primitive(PrimitiveType::U128));
            aggregates.allocate(crate::AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "Unrelated".into(),
                source_fingerprint: 1,
            });
        }
        let definition = aggregates.allocate(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Key".into(),
            source_fingerprint: 2,
        });
        aggregates
            .set_source(
                definition,
                crate::AggregateSourceId::with_identity(
                    7,
                    jai_base::TextRange::new(10, 20),
                    crate::test_support::source_nominal_identity(source_identity),
                ),
            )
            .unwrap();
        let key = types.intern(crate::Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let boolean = types.intern(crate::Type::Primitive(PrimitiveType::Bool));
        let callback = types.intern(crate::Type::Procedure {
            parameters: vec![crate::ProcedureParameter {
                name: Some("key".into()),
                ty: key,
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            }],
            returns: vec![boolean],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: Vec::new(),
            calling_convention: crate::CallingConvention::Jai,
            context: true,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let mut constants = ConstantInterner::new();
        let callable = crate::ExecutableCallableIdentity {
            origin: crate::ExecutableCallableOrigin::Declaration {
                provider: crate::ExecutableProviderDeclaration {
                    source: crate::ExecutableSourceIdentity {
                        owner: jai_base::SourceOwnerIdentity::Instance(
                            jai_base::InstanceSourceOwner {
                                unit: jai_base::UnitId(1),
                                instance: jai_base::UnitInstanceFingerprint(source_identity),
                            },
                        ),
                        revision: jai_base::SourceRevision(1),
                    },
                    declaration_slot: 1,
                    declaration_fingerprint: [1; 32],
                },
                body_slot: 1,
                body_fingerprint: [1; 32],
            },
            specialization: None,
        };
        let procedure = constants.intern(ConstantValue::Procedure {
            symbol: "key_equal$stable".into(),
            ty: callback,
            callable,
        });

        assert!(
            constants.stable_fingerprint(procedure, &types).is_none(),
            "aggregate types require their definition store"
        );
        constants
            .stable_fingerprint_with_aggregates(procedure, &types, &aggregates)
            .expect("procedure signature with a sourced aggregate type")
    };

    let first = make_fingerprint([42; 32], false);
    assert_eq!(first, make_fingerprint([42; 32], true));
    assert_ne!(first, make_fingerprint([43; 32], true));
}

#[test]
fn colliding_const_ids_hash_by_content_and_remap() {
    jai_base::run_on_compiler_stack(|| {
        let mut source = ConstantInterner::new();
        let mut target = ConstantInterner::new();
        let three_source = source.intern(ConstantValue::Integer(3.into()));
        let _dummy = target.intern(ConstantValue::Integer(99.into()));
        let three_target = target.intern(ConstantValue::Integer(3.into()));
        assert_ne!(three_source, three_target);
        let source_extent = constant_expression(ConstantExpressionKind::Infix {
            operator: ConstantBinaryOperation::Add,
            left: Box::new(constant_expression(ConstantExpressionKind::Resolved(
                three_source,
            ))),
            right: Box::new(constant_expression(ConstantExpressionKind::Literal(
                "1".into(),
            ))),
            float_precision: ConstantFloatPrecision::Untyped,
        });
        let mut source_hash = blake3::Hasher::new();
        source_extent.feed_canonical_fingerprint(&mut source_hash, &source);
        let mapped = source_extent
            .try_map_resolved(&mut |id| {
                let value = source.get(id).cloned().expect("source constant");
                Ok::<_, ()>(target.intern(value))
            })
            .expect("remap");
        let mut target_hash = blake3::Hasher::new();
        mapped.feed_canonical_fingerprint(&mut target_hash, &target);
        assert_eq!(source_hash.finalize(), target_hash.finalize());
        assert!(
            matches!(mapped.kind(),ConstantExpressionKind::Infix{left,..} if left.kind()==&ConstantExpressionKind::Resolved(three_target))
        );
    });
}

#[test]
fn expression_rewrites_reach_every_branch_of_ifx() {
    let binder = crate::GenericParameterId([7; 32]);
    let conditional = constant_expression(ConstantExpressionKind::Conditional {
        condition: Box::new(constant_expression(ConstantExpressionKind::Resolved(
            ConstId::Interned(1),
        ))),
        then: Box::new(constant_expression(ConstantExpressionKind::Binder(binder))),
        otherwise: Box::new(constant_expression(ConstantExpressionKind::Name(
            "fallback".into(),
        ))),
    });
    assert!(conditional.has_binder());
    assert_eq!(conditional.binder_identities().collect::<Vec<_>>(), vec![
        binder
    ]);

    let bound = conditional.bind_identities(&BTreeMap::from([(binder, ConstId::Interned(2))]));
    assert!(!bound.has_binder());

    let remapped = bound
        .try_map_resolved(&mut |id| match id {
            ConstId::Interned(id) => Ok(ConstId::Interned(id + 10)),
            ConstId::PublishedImage(_) => Err(()),
        })
        .unwrap()
        .bind_names(&mut |_, node| {
            Ok::<_, ()>(node.with_kind(ConstantExpressionKind::Resolved(ConstId::Interned(3))))
        })
        .unwrap();
    let ConstantExpressionKind::Conditional {
        condition,
        then,
        otherwise,
    } = remapped.kind()
    else {
        panic!("conditional rewrite retains its outer operation");
    };
    assert_eq!(
        condition.kind(),
        &ConstantExpressionKind::Resolved(ConstId::Interned(11))
    );
    assert_eq!(
        then.kind(),
        &ConstantExpressionKind::Resolved(ConstId::Interned(12))
    );
    assert_eq!(
        otherwise.kind(),
        &ConstantExpressionKind::Resolved(ConstId::Interned(3))
    );
    assert_eq!(remapped.source(), bound.source());
}
