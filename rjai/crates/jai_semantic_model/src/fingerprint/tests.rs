use jai_base::{Fnv64, TextRange};

use super::feed_constant_value;
use crate::*;

#[test]
fn local_float_fingerprint_uses_numeric_identity() {
    let fingerprint = |lexeme: &str| {
        let mut hash = Fnv64::new();
        feed_constant_value(
            &mut hash,
            &ConstantValue::Float(FloatLiteral {
                lexeme: lexeme.to_owned(),
                kind: jai_parse::NumberKind::DecimalFloat,
            }),
        );
        hash.finish()
    };
    assert_eq!(fingerprint("1.0"), fingerprint("1.00"));
    assert_ne!(fingerprint("1.0"), fingerprint("1.00000000000000000001"));
}

#[test]
fn interned_and_published_metadata_ids_keep_distinct_fingerprints() {
    let fingerprint = |value: &ConstantValue| {
        let mut hash = Fnv64::new();
        feed_constant_value(&mut hash, value);
        hash.finish()
    };

    assert_ne!(
        fingerprint(&ConstantValue::Any {
            witness: TypeId(1),
            payload: ConstId::Interned(7),
        }),
        fingerprint(&ConstantValue::Any {
            witness: TypeId(1),
            payload: ConstId::PublishedImage(7),
        })
    );
    assert_ne!(
        fingerprint(&ConstantValue::TypeInfo {
            owner: MetadataOwnerId(1),
            id: TypeInfoId::Interned(7),
        }),
        fingerprint(&ConstantValue::TypeInfo {
            owner: MetadataOwnerId(1),
            id: TypeInfoId::PublishedImage(7),
        })
    );
}

#[test]
fn data_pointer_fingerprints_use_the_canonical_signed_byte_addend() {
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let from_elements = ByteAddend::from_elements(&1.into(), 4);
    let from_bytes = ByteAddend::from_bytes(4.into());
    assert_eq!(from_elements, from_bytes);

    let root = ConstantValue::DataPointer {
        target: "backing".into(),
        addend: ByteAddend::zero(),
    };
    let interior = ConstantValue::DataPointer {
        target: "backing".into(),
        addend: from_elements,
    };
    assert_ne!(
        constants.stable_fingerprint_value(&root, &types),
        constants.stable_fingerprint_value(&interior, &types),
    );
}

#[test]
fn canonical_type_consumers_fail_closed_at_the_budget() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut type_id = types.intern(Type::Primitive(PrimitiveType::S64));
        let expected = |body: &[u8]| {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"jai-type-fingerprint-v1\0");
            hasher.update(body);
            *hasher.finalize().as_bytes()
        };
        let mut digest = expected(&[b"primitive".as_slice(), &[PrimitiveType::S64 as u8]].concat());
        for _ in 0..MAX_TYPE_NESTING {
            type_id = types.intern(Type::Pointer {
                pointee: type_id,
                typed: true,
            });
            digest = expected(&[b"pointer\x01child\0".as_slice(), &digest].concat());
        }
        assert_eq!(
            types.stable_fingerprint(type_id),
            Some(SemanticFingerprint(digest))
        );
        type_id = types.intern(Type::Pointer {
            pointee: type_id,
            typed: true,
        });
        assert!(type_to_string(&types, &AggregateStore::new(), type_id).is_none());
        assert!(types.fingerprint(type_id).is_none());
        assert!(types.stable_fingerprint(type_id).is_none());
    });
}

#[test]
fn fingerprints_are_structural_and_deterministic() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let a = {
            let element = types.intern(Type::Primitive(PrimitiveType::S32));
            types.intern(Type::ArrayView { element })
        };
        let b = {
            let element = types.intern(Type::Primitive(PrimitiveType::S32));
            types.intern(Type::ArrayView { element })
        };
        let c = {
            let element = types.intern(Type::Primitive(PrimitiveType::S64));
            types.intern(Type::ArrayView { element })
        };
        assert_eq!(types.fingerprint(a), types.fingerprint(b));
        assert_ne!(types.fingerprint(a), types.fingerprint(c));
        assert_eq!(types.stable_fingerprint(a), types.stable_fingerprint(b));
        assert_ne!(types.stable_fingerprint(a), types.stable_fingerprint(c));
        assert_eq!(types.stable_fingerprint(a).unwrap().0.len(), 32);
    });
}

#[test]
fn stable_type_fingerprints_ignore_session_ids() {
    jai_base::run_on_compiler_stack(|| {
        let mut first = TypeInterner::new();
        let first_id = crate::test_support::procedure_type(
            &mut first,
            Some(("value", PrimitiveType::S32)),
            PrimitiveType::S64,
        );
        let mut second = TypeInterner::new();
        second.intern(Type::Primitive(PrimitiveType::U128));
        let second_id = crate::test_support::procedure_type(
            &mut second,
            Some(("value", PrimitiveType::S32)),
            PrimitiveType::S64,
        );
        assert_eq!(
            first.stable_fingerprint(first_id),
            second.stable_fingerprint(second_id)
        );
    });
}

#[test]
fn exact_type_material_retains_complete_child_structure_without_local_ids() {
    fn material(types: &TypeInterner, ty: TypeId) -> Vec<u8> {
        let projection = super::TypeFingerprintGraph::Interner(types)
            .project_inner(
                ty,
                &mut std::collections::BTreeMap::new(),
                0,
                None,
                &mut super::TypeProjectionMode::exact_with(&mut |_| None),
            )
            .unwrap();
        let super::TypeIdentityProjection::Material(material) = projection else {
            panic!("exact mode must return complete material");
        };
        material
    }

    let mut first = TypeInterner::new();
    let byte = first.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = first.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let child = material(&first, byte);
    let parent = material(&first, pointer);
    assert!(
        parent.windows(child.len()).any(|bytes| bytes == child),
        "the parent must retain its complete child material, not only the child digest"
    );

    let mut second = TypeInterner::new();
    let second_byte = second.intern(Type::Primitive(PrimitiveType::U8));
    second.intern(Type::FixedArray {
        element: second_byte,
        length: 17,
    });
    let second_pointer = second.intern(Type::Pointer {
        pointee: second_byte,
        typed: true,
    });
    assert_ne!(
        pointer, second_pointer,
        "the control deliberately varies local allocation order"
    );
    assert_eq!(parent, material(&second, second_pointer));
    let signed_byte = first.intern(Type::Primitive(PrimitiveType::S8));
    let signed_pointer = first.intern(Type::Pointer {
        pointee: signed_byte,
        typed: true,
    });
    assert_ne!(
        parent,
        material(&first, signed_pointer),
        "equal pointer storage width cannot erase its selected child type"
    );
}

fn procedure_with_names(
    parameter_names: Vec<Option<&str>>,
    return_names: Vec<Option<&str>>,
    specialization_key: Vec<ProcedureSpecialization>,
    generic_type: Option<TypeId>,
) -> Type {
    let return_count = return_names.len();
    Type::Procedure {
        parameters: parameter_names
            .into_iter()
            .map(|name| ProcedureParameter {
                name: name.map(str::to_owned),
                ty: TypeId(1),
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            })
            .collect(),
        returns: vec![TypeId(1); return_names.len()],
        return_names: return_names
            .into_iter()
            .map(|name| name.map(str::to_owned))
            .collect(),
        directives: Default::default(),
        must_returns: vec![false; return_count],
        generic_parameters: vec![GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: generic_type,
            restriction: None,
            compile_time: true,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        }],
        calling_convention: CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key,
    }
}

#[test]
fn compact_fingerprints_frame_parameter_and_return_names() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let parameter_ab_none = types.intern(procedure_with_names(
            vec![Some("ab"), None],
            vec![],
            Vec::new(),
            Some(TypeId(1)),
        ));
        let parameter_a_b = types.intern(procedure_with_names(
            vec![Some("a"), Some("b")],
            vec![],
            Vec::new(),
            Some(TypeId(1)),
        ));
        let return_ab_none = types.intern(procedure_with_names(
            vec![],
            vec![Some("ab"), None],
            Vec::new(),
            Some(TypeId(1)),
        ));
        let return_a_b = types.intern(procedure_with_names(
            vec![],
            vec![Some("a"), Some("b")],
            Vec::new(),
            Some(TypeId(1)),
        ));
        assert_ne!(
            types.fingerprint(parameter_ab_none),
            types.fingerprint(parameter_a_b)
        );
        assert_ne!(
            types.fingerprint(return_ab_none),
            types.fingerprint(return_a_b)
        );
        assert_ne!(
            types.stable_fingerprint(parameter_ab_none),
            types.stable_fingerprint(parameter_a_b)
        );
        assert_ne!(
            types.stable_fingerprint(return_ab_none),
            types.stable_fingerprint(return_a_b)
        );
    });
}

#[test]
fn procedure_fingerprints_preserve_directives_without_a_return_slot() {
    let mut types = TypeInterner::new();
    let mut procedure = procedure_with_names(vec![], vec![], Vec::new(), None);
    let plain = types.intern(procedure.clone());
    let Type::Procedure { directives, .. } = &mut procedure else {
        unreachable!()
    };
    *directives = jai_base::ProcFlags::MUST.directives();
    let marked = types.intern(procedure);
    assert_ne!(types.fingerprint(plain), types.fingerprint(marked));
    assert_ne!(
        types.stable_fingerprint(plain),
        types.stable_fingerprint(marked)
    );
}

#[test]
fn procedure_fingerprints_distinguish_absent_and_present_variadic_parameters() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let procedure = procedure_with_names(vec![Some("items")], vec![], Vec::new(), None);
        let mut variadic = procedure.clone();
        let Type::Procedure {
            variadic_parameter, ..
        } = &mut variadic
        else {
            unreachable!()
        };
        *variadic_parameter = Some(0);
        let plain = types.intern(procedure);
        let variadic = types.intern(variadic);
        assert_ne!(types.fingerprint(plain), types.fingerprint(variadic));
        assert_ne!(
            types.stable_fingerprint(plain),
            types.stable_fingerprint(variadic)
        );
    });
}

#[test]
fn compact_fingerprints_frame_specialization_keys_and_generic_type_state() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let scalar = types.intern(Type::Primitive(crate::PrimitiveType::U8));
        let domain = crate::ValueKeyDomain {
            universe: crate::SemanticUniverseId::fresh(),
            target: crate::TargetSpec::of(crate::Target::LinuxX64),
        };
        let value = |byte| {
            ProcedureSpecializationValue::Value(std::sync::Arc::new(crate::NormalizedValueKey {
                domain,
                ty: scalar,
                storage: crate::StorageValueKey::new([crate::StorageKeyRun::Bytes(vec![byte])], &[
                ])
                .unwrap(),
            }))
        };
        let ab = types.intern(procedure_with_names(
            vec![],
            vec![],
            vec![ProcedureSpecialization {
                slot: ProcedureSpecializationSlot::Generic(0),
                value: value(1),
            }],
            Some(TypeId(1)),
        ));
        let a_b = types.intern(procedure_with_names(
            vec![],
            vec![],
            vec![
                ProcedureSpecialization {
                    slot: ProcedureSpecializationSlot::Generic(0),
                    value: value(1),
                },
                ProcedureSpecialization {
                    slot: ProcedureSpecializationSlot::Generic(1),
                    value: value(2),
                },
            ],
            Some(TypeId(1)),
        ));
        let absent = types.intern(procedure_with_names(vec![], vec![], Vec::new(), None));
        let unresolved = types.intern(procedure_with_names(
            vec![],
            vec![],
            Vec::new(),
            Some(TypeId(u32::MAX)),
        ));
        assert_ne!(types.fingerprint(ab), types.fingerprint(a_b));
        assert_ne!(types.fingerprint(absent), types.fingerprint(unresolved));
        assert!(types.stable_fingerprint(ab).is_none());
        assert!(types.stable_fingerprint(a_b).is_none());
        assert_ne!(
            types.stable_fingerprint(absent),
            types.stable_fingerprint(unresolved)
        );
    });
}

#[test]
fn aggregate_fingerprints_require_durable_definition_identity() {
    jai_base::run_on_compiler_stack(|| {
        let source = AggregateSourceId::with_identity(
            7,
            TextRange::new(10, 20),
            crate::test_support::source_nominal_identity([42; 32]),
        );

        let mut first_types = TypeInterner::new();
        let mut first_aggregates = AggregateStore::new();
        let first_definition = first_aggregates.allocate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Original".into(),
            source_fingerprint: 1,
        });
        first_aggregates
            .set_source(first_definition, source)
            .unwrap();
        let first = first_types.intern(Type::Aggregate {
            definition: first_definition,
            arguments: Vec::new(),
        });

        let mut second_types = TypeInterner::new();
        let mut second_aggregates = AggregateStore::new();
        second_aggregates.allocate(AggregateKey {
            kind: AggregateKind::Union,
            qualified_name: "Unrelated".into(),
            source_fingerprint: 99,
        });
        let second_definition = second_aggregates.allocate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Alias".into(),
            source_fingerprint: 2,
        });
        second_aggregates
            .set_source(second_definition, source)
            .unwrap();
        let second = second_types.intern(Type::Aggregate {
            definition: second_definition,
            arguments: Vec::new(),
        });

        assert!(first_types.stable_fingerprint(first).is_none());
        assert!(second_types.stable_fingerprint(second).is_none());
        assert_eq!(
            first_types.stable_fingerprint_with_aggregates(first, &first_aggregates),
            second_types.stable_fingerprint_with_aggregates(second, &second_aggregates)
        );
    });
}

#[test]
fn exact_aggregate_type_material_retains_primitive_constant_values() {
    use super::{
        TypeFingerprintGraph, TypeIdentityLeaf, TypeIdentityProjection, TypeProjectionMode,
    };

    let source = AggregateSourceId::with_identity(
        7,
        TextRange::new(10, 20),
        crate::test_support::source_nominal_identity([42; 32]),
    );
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let definition = aggregates.allocate(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Parameterized".into(),
        source_fingerprint: 1,
    });
    aggregates.set_source(definition, source).unwrap();
    let integer = |value: i64| AggregateArgument::Constant(ConstantValue::Integer(value.into()));
    let first = types.intern(Type::Aggregate {
        definition,
        arguments: vec![integer(7)],
    });
    let second = types.intern(Type::Aggregate {
        definition,
        arguments: vec![integer(8)],
    });
    let value_type = types.intern(Type::Primitive(crate::PrimitiveType::U8));
    let value = crate::NormalizedSubstitutionValue::from_normalized_input(
        std::sync::Arc::new(crate::NormalizedValueKey {
            domain: crate::ValueKeyDomain {
                universe: crate::SemanticUniverseId::fresh(),
                target: crate::TargetSpec::of(crate::Target::LinuxX64),
            },
            ty: value_type,
            storage: crate::StorageValueKey::new([crate::StorageKeyRun::Bytes(vec![1])], &[])
                .unwrap(),
        }),
        crate::SubstitutionRepresentation::Retained,
    );
    let selected_arguments = types.intern(Type::Aggregate {
        definition,
        arguments: vec![
            AggregateArgument::Value(value.clone()),
            AggregateArgument::Value(value),
            integer(7),
        ],
    });
    let mut sites = Vec::new();
    let mut selected_leaf = |leaf: TypeIdentityLeaf<'_>| match leaf {
        TypeIdentityLeaf::Nominal(leaf) => leaf.identity.naming_projection_bytes(),
        TypeIdentityLeaf::Value(value) => {
            let super::TypeValueSite::Aggregate(site) = value.site else {
                panic!("an aggregate value must retain its aggregate site");
            };
            sites.push(site);
            Some(vec![1])
        },
        TypeIdentityLeaf::Constant(value) => {
            sites.push(value.site);
            Some(vec![2])
        },
    };
    assert!(
        TypeFingerprintGraph::Interner(&types)
            .project_inner(
                selected_arguments,
                &mut Default::default(),
                0,
                Some(&aggregates),
                &mut TypeProjectionMode::exact_with(&mut selected_leaf),
            )
            .is_some()
    );
    assert_eq!(
        sites,
        (0..3)
            .map(|argument| super::AggregateArgumentSite {
                definition,
                argument
            })
            .collect::<Vec<_>>()
    );
    let outer = types.intern(Type::Aggregate {
        definition,
        arguments: vec![
            AggregateArgument::Type(selected_arguments),
            AggregateArgument::Type(selected_arguments),
        ],
    });
    let mut paths = Vec::new();
    let mut nominal_paths = Vec::new();
    let mut nested_leaf = |leaf: TypeIdentityLeaf<'_>| match leaf {
        TypeIdentityLeaf::Nominal(leaf) => {
            nominal_paths.push(leaf.type_path.to_vec());
            leaf.identity.naming_projection_bytes()
        },
        TypeIdentityLeaf::Value(value) => {
            paths.push(value.type_path.to_vec());
            Some(vec![1])
        },
        TypeIdentityLeaf::Constant(value) => {
            paths.push(value.type_path.to_vec());
            Some(vec![2])
        },
    };
    assert!(
        TypeFingerprintGraph::Interner(&types)
            .project_inner(
                outer,
                &mut Default::default(),
                0,
                Some(&aggregates),
                &mut TypeProjectionMode::exact_with(&mut nested_leaf),
            )
            .is_some()
    );
    for (outer_argument, group) in paths.as_chunks::<3>().0.iter().enumerate() {
        let expected = vec![super::TypeProjectionStep::Child {
            parent: outer,
            role: super::TypeChildRole::AggregateArgument(outer_argument),
        }];
        assert!(group.iter().all(|path| *path == expected));
    }
    assert_eq!(paths.len(), 6);
    assert_eq!(nominal_paths.len(), 3);
    assert!(nominal_paths[0].is_empty());
    assert_eq!(nominal_paths[1], paths[0]);
    assert_eq!(nominal_paths[2], paths[3]);
    let float = |bits: u64| {
        AggregateArgument::Constant(ConstantValue::Float(FloatLiteral {
            lexeme: format!("0h{bits:016x}"),
            kind: jai_parse::NumberKind::HexFloat,
        }))
    };
    let first_nan = types.intern(Type::Aggregate {
        definition,
        arguments: vec![float(0x7FF8_0000_0000_0001)],
    });
    let second_nan = types.intern(Type::Aggregate {
        definition,
        arguments: vec![float(0xFFF8_0000_0000_0001)],
    });
    let mut code_node = jai_codetree::CodeNode::unbound(
        jai_codetree::CodeNodeId(0),
        jai_codetree::CodeNodeKind::Ident,
    );
    code_node.text = Some("selected".into());
    let code_tree = jai_codetree::CodeTree::from_syntax(code_node.id, vec![code_node]).unwrap();
    let mut code_store = jai_codetree::CodeTreeStore::new();
    let code_pin = code_store.publish(code_tree).unwrap();
    let code = ConstantValue::Code {
        owner: code_store.owner().into(),
        handle: code_store.code_handle(code_pin.version()).unwrap(),
    };
    let code_graph = jai_codetree::CodeGraphImage::close(code_pin.clone(), |_, _| None).unwrap();
    let mut other_node = jai_codetree::CodeNode::unbound(
        jai_codetree::CodeNodeId(0),
        jai_codetree::CodeNodeKind::Ident,
    );
    other_node.text = Some("selected".into());
    let other_tree = jai_codetree::CodeTree::from_syntax(other_node.id, vec![other_node]).unwrap();
    let mut other_store = jai_codetree::CodeTreeStore::new();
    let other_pin = other_store.publish(other_tree).unwrap();
    let other_graph = jai_codetree::CodeGraphImage::close(other_pin.clone(), |_, _| None).unwrap();
    let other = ConstantValue::Code {
        owner: other_store.owner().into(),
        handle: other_store.code_handle(other_pin.version()).unwrap(),
    };
    let code_type = types.intern(Type::Aggregate {
        definition,
        arguments: vec![AggregateArgument::Constant(code.clone())],
    });
    let shared_code = types.intern(Type::Aggregate {
        definition,
        arguments: vec![
            AggregateArgument::Constant(code.clone()),
            AggregateArgument::Constant(code.clone()),
        ],
    });
    let distinct_code = types.intern(Type::Aggregate {
        definition,
        arguments: vec![
            AggregateArgument::Constant(code.clone()),
            AggregateArgument::Constant(other.clone()),
        ],
    });
    let encode = |ty| {
        let mut leaf = |selected: TypeIdentityLeaf<'_>| match selected {
            TypeIdentityLeaf::Nominal(leaf) => leaf.identity.naming_projection_bytes(),
            TypeIdentityLeaf::Value(_) => None,
            TypeIdentityLeaf::Constant(value) => match value.value {
                ConstantValue::Integer(value) => {
                    Some([b"integer".as_slice(), &value.to_signed_bytes_le()].concat())
                },
                ConstantValue::Float(value) => {
                    Some([b"float".as_slice(), &value.value_identity()?].concat())
                },
                _ => None,
            },
        };
        let result = TypeFingerprintGraph::Interner(&types)
            .project_inner(
                ty,
                &mut Default::default(),
                0,
                Some(&aggregates),
                &mut TypeProjectionMode::exact_with(&mut leaf),
            )
            .unwrap();
        let TypeIdentityProjection::Material(material) = result else {
            panic!("exact type projection retains structural material");
        };
        material
    };
    assert_eq!(encode(first), encode(first));
    assert_ne!(encode(first), encode(second));
    assert_ne!(encode(first_nan), encode(second_nan));
    let mut selected = None;
    let mut leaf = |leaf: TypeIdentityLeaf<'_>| match leaf {
        TypeIdentityLeaf::Nominal(leaf) => leaf.identity.naming_projection_bytes(),
        TypeIdentityLeaf::Constant(value) => {
            selected = Some(value.value.clone());
            None
        },
        TypeIdentityLeaf::Value(_) => None,
    };
    assert!(
        TypeFingerprintGraph::Interner(&types)
            .project_inner(
                code_type,
                &mut Default::default(),
                0,
                Some(&aggregates),
                &mut TypeProjectionMode::exact_with(&mut leaf),
            )
            .is_none()
    );
    assert_eq!(
        selected,
        Some(code.clone()),
        "the original Code leaf is retained"
    );

    let encode_graph = |ty| {
        let target = FrozenTarget::of(Target::LinuxX64);
        let mut output = OutputProjectionBuilder::new_exact(&target);
        let mut leaf = |leaf: TypeIdentityLeaf<'_>| match leaf {
            TypeIdentityLeaf::Nominal(leaf) => leaf.identity.naming_projection_bytes(),
            TypeIdentityLeaf::Constant(value) => {
                let graph = if *value.value == code {
                    &code_graph
                } else if *value.value == other {
                    &other_graph
                } else {
                    return None;
                };
                let reference = CodeReferenceKey {
                    graph: graph.revision_identity(),
                    node: graph.primary().root,
                    kind: CodeReferenceKind::Code,
                };
                output
                    .prepare_code_node(
                        graph.primary(),
                        reference.node,
                        |output| {
                            output.append_record(b"selected source");
                            Ok::<_, ()>(())
                        },
                        |output, node| {
                            output.append_record(node.text.as_deref().unwrap().as_bytes());
                            Ok::<_, ()>(())
                        },
                    )
                    .ok()?;
                let OutputReference::Code(material) = output.code_reference(&reference)? else {
                    return None;
                };
                Some(material.into_vec())
            },
            TypeIdentityLeaf::Value(_) => None,
        };
        let projection = TypeFingerprintGraph::Interner(&types)
            .project_inner(
                ty,
                &mut Default::default(),
                0,
                Some(&aggregates),
                &mut TypeProjectionMode::exact_with(&mut leaf),
            )
            .unwrap();
        let TypeIdentityProjection::Material(material) = projection else {
            panic!("exact type projection retains structural material");
        };
        output.append_record(&material);
        output.finish().exact_material().unwrap().clone()
    };
    assert_ne!(
        encode_graph(shared_code),
        encode_graph(distinct_code),
        "same-handle aliases remain distinct from equal-content recaptures"
    );
}
