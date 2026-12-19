use jai_base::{TextRange, TypeInfoId};
use jai_codetree::{CodeHandle, CodeNodeHandle, CodeNodeId, CodeTreeVersion};
use jai_semantic_model::{
    AggregateKey, AggregateKind, AggregateSourceId, ConstantValue, MetadataOwnerId, PrimitiveType,
    SemanticStoreOwner, Type,
};
use num_bigint::BigInt;

#[test]
fn floating_constant_fingerprints_follow_values_not_spelling() {
    use jai_parse::NumberKind;
    use jai_semantic_model::FloatLiteral;

    let owner = SemanticStoreOwner::new();
    let literal = |lexeme: &str, kind| {
        owner.intern_constant(ConstantValue::Float(FloatLiteral {
            lexeme: lexeme.to_owned(),
            kind,
        }))
    };
    let one = literal("1.0", NumberKind::DecimalFloat);
    let same = literal("1.00", NumberKind::DecimalFloat);
    let hex_one = literal("0x1.0p0", NumberKind::HexFloat);
    let exact_neighbor = literal("1.00000000000000000001", NumberKind::DecimalFloat);
    let positive_zero = literal("0.0", NumberKind::DecimalFloat);
    let negative_zero = literal("-0.0", NumberKind::DecimalFloat);
    let short_bits = literal("0h0001", NumberKind::HexFloat);
    let full_bits = literal("0h00000001", NumberKind::HexFloat);
    let double_bits = literal("0h0000000000000001", NumberKind::HexFloat);
    let nan = literal("nan", NumberKind::DecimalFloat);
    let nan_upper = literal("NaN", NumberKind::DecimalFloat);
    let infinity = literal("inf", NumberKind::DecimalFloat);
    let negative_infinity = literal("-inf", NumberKind::DecimalFloat);
    let image = owner.snapshot();
    let records = owner.records();
    assert_eq!(
        records.stable_constant_fingerprint(one),
        records.stable_constant_fingerprint(same)
    );
    assert_eq!(
        records.stable_constant_fingerprint(one),
        records.stable_constant_fingerprint(hex_one)
    );
    assert_ne!(
        records.stable_constant_fingerprint(one),
        records.stable_constant_fingerprint(exact_neighbor)
    );
    assert_ne!(
        records.stable_constant_fingerprint(positive_zero),
        records.stable_constant_fingerprint(negative_zero)
    );
    assert_eq!(
        records.stable_constant_fingerprint(short_bits),
        records.stable_constant_fingerprint(full_bits)
    );
    assert_ne!(
        records.stable_constant_fingerprint(short_bits),
        records.stable_constant_fingerprint(double_bits)
    );
    assert!(records.stable_constant_fingerprint(nan).is_some());
    assert_eq!(
        records.stable_constant_fingerprint(nan),
        records.stable_constant_fingerprint(nan_upper)
    );
    assert!(records.stable_constant_fingerprint(infinity).is_some());
    assert_ne!(
        records.stable_constant_fingerprint(infinity),
        records.stable_constant_fingerprint(negative_infinity)
    );
    assert_eq!(
        records.stable_constant_fingerprint(one),
        image.constants().stable_fingerprint_with_aggregates(
            same,
            image.types(),
            image.aggregates()
        )
    );
}

#[test]
fn typed_float_fingerprints_use_selected_width_without_losing_authored_spelling() {
    use jai_parse::NumberKind;
    use jai_semantic_model::{FloatLiteral, TargetSpec};

    let owner = SemanticStoreOwner::new();
    let f32_type = owner.intern_type(Type::Primitive(PrimitiveType::F32));
    let f64_type = owner.intern_type(Type::Primitive(PrimitiveType::F64));
    let literal = |lexeme: &str| {
        owner.intern_constant(ConstantValue::Float(FloatLiteral {
            lexeme: lexeme.to_owned(),
            kind: NumberKind::DecimalFloat,
        }))
    };
    let one = literal("1.0");
    let close = literal("1.00000001");
    let records = owner.records();
    let target = TargetSpec::linux_x86_64();
    assert_eq!(
        records.stable_typed_constant_fingerprint(one, f32_type, &target),
        records.stable_typed_constant_fingerprint(close, f32_type, &target)
    );
    assert_ne!(
        records.stable_typed_constant_fingerprint(one, f64_type, &target),
        records.stable_typed_constant_fingerprint(close, f64_type, &target)
    );
    assert!(matches!(
        records.constant_record(close).as_deref(),
        Some(ConstantValue::Float(value)) if value.lexeme == "1.00000001"
    ));
}

#[test]
fn typed_float_array_fingerprints_use_the_element_width() {
    use jai_parse::NumberKind;
    use jai_semantic_model::{FloatLiteral, TargetSpec};

    let owner = SemanticStoreOwner::new();
    let element = owner.intern_type(Type::Primitive(PrimitiveType::F32));
    let array = owner.intern_type(Type::FixedArray { element, length: 1 });
    let make = |lexeme: &str| {
        let value = owner.intern_constant(ConstantValue::Float(FloatLiteral {
            lexeme: lexeme.to_owned(),
            kind: NumberKind::DecimalFloat,
        }));
        owner.intern_constant(ConstantValue::ArrayStorage {
            ty: array,
            fields: vec![(None, value)],
            trailing_bytes: Vec::new(),
        })
    };
    let one = make("1.0");
    let close = make("1.00000001");
    let records = owner.records();
    let target = TargetSpec::linux_x86_64();
    assert_eq!(
        records.stable_typed_constant_fingerprint(one, array, &target),
        records.stable_typed_constant_fingerprint(close, array, &target)
    );
}

#[test]
fn typed_nonfloat_aggregate_keeps_its_existing_fingerprint() {
    let owner = SemanticStoreOwner::new();
    let element = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let view = owner.intern_type(Type::ArrayView { element });
    let count = owner.intern_constant(ConstantValue::Integer(0.into()));
    let value = owner.intern_constant(ConstantValue::Aggregate {
        ty: view,
        fields: vec![(Some("count".into()), count)],
    });
    let records = owner.records();
    let untyped = records.stable_constant_fingerprint(value);
    assert!(untyped.is_some());
    assert_eq!(
        records.stable_typed_constant_fingerprint(
            value,
            view,
            &jai_semantic_model::TargetSpec::linux_x86_64()
        ),
        untyped
    );
}

#[test]
fn records_and_sealed_stores_share_constant_fingerprints_and_distinguish_data() {
    let owner = SemanticStoreOwner::new();
    let element = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let storage_type = owner.intern_type(Type::FixedArray { element, length: 2 });
    let first = owner.intern_constant(ConstantValue::Integer(BigInt::from(37)));
    let second = owner.intern_constant(ConstantValue::Integer(BigInt::from(91)));

    let make_storage = |left: &str, right: &str, tail: &[u8]| {
        owner.intern_constant(ConstantValue::ArrayStorage {
            ty: storage_type,
            fields: vec![
                (Some(left.to_owned()), first),
                (Some(right.to_owned()), second),
            ],
            trailing_bytes: tail.to_vec(),
        })
    };
    let original = make_storage("left", "right", &[0xA5, 0x3C]);
    let changed_value = owner.intern_constant(ConstantValue::ArrayStorage {
        ty: storage_type,
        fields: vec![
            (Some("left".to_owned()), second),
            (Some("right".to_owned()), second),
        ],
        trailing_bytes: vec![0xA5, 0x3C],
    });
    let changed_field = make_storage("first", "right", &[0xA5, 0x3C]);
    let changed_order = owner.intern_constant(ConstantValue::ArrayStorage {
        ty: storage_type,
        fields: vec![
            (Some("right".to_owned()), second),
            (Some("left".to_owned()), first),
        ],
        trailing_bytes: vec![0xA5, 0x3C],
    });
    let changed_tail = make_storage("left", "right", &[0xA5, 0x3D]);

    let image = owner.snapshot();
    let records = owner.records();
    let sealed_fingerprint = image
        .constants()
        .stable_fingerprint_with_aggregates(original, image.types(), image.aggregates())
        .expect("ordinary aggregate constant has a persistent fingerprint");
    assert_eq!(
        records.stable_constant_fingerprint(original),
        Some(sealed_fingerprint),
        "the operation records view and immutable store image describe one value"
    );

    let original_fingerprint = records
        .stable_constant_fingerprint(original)
        .expect("original fingerprint");
    assert_ne!(
        Some(original_fingerprint),
        records.stable_constant_fingerprint(changed_value),
        "non-default nested values contribute to the fingerprint"
    );
    assert_ne!(
        Some(original_fingerprint),
        records.stable_constant_fingerprint(changed_field),
        "field names contribute to the fingerprint"
    );
    assert_ne!(
        Some(original_fingerprint),
        records.stable_constant_fingerprint(changed_order),
        "field order contributes to the fingerprint"
    );
    assert_ne!(
        Some(original_fingerprint),
        records.stable_constant_fingerprint(changed_tail),
        "trailing bytes contribute to the fingerprint"
    );
}

#[test]
fn records_constant_fingerprints_use_nominal_source_identity() {
    fn aggregate_type_fingerprint(source_identity: [u8; 32], name: &str) -> Vec<u8> {
        let unit = jai_base::UnitId(1);
        let file = jai_base::FileId(1);
        let instance = jai_base::UnitInstanceFingerprint(source_identity);
        let mut declarations = jai_semantic_model::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                unit,
                jai_semantic_model::FileNamespaceId::Instance(instance),
            )),
            file,
        );
        let birth = declarations.issue().unwrap();
        let mut scopes = jai_semantic_model::ScopeIdentityIssuer::default();
        let scope = jai_semantic_model::LogicalScopeIdentity::from_issued_scope(
            jai_base::SourceOwnerIdentity::Instance(unit),
            file,
            scopes.issue(),
        );
        let nominal = jai_semantic_model::SourceNominalIdentity::from_source_birth(
            jai_codetree::CodeSemanticOwner {
                source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit,
                    instance,
                }),
                file,
                revision: jai_base::SourceRevision(1),
            },
            scope,
            &birth,
        )
        .unwrap();
        let owner = SemanticStoreOwner::new();
        let definition = owner.allocate_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.to_owned(),
            source_fingerprint: 7,
        });
        assert!(
            owner
                .aggregates_mut()
                .set_source(
                    definition,
                    AggregateSourceId::with_identity(
                        11,
                        TextRange::new(4, 16),
                        jai_semantic_model::NominalDefinitionIdentity::Source(nominal)
                    ),
                )
                .is_ok()
        );
        let ty = owner.intern_type(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let value = owner.intern_constant(ConstantValue::Type(ty));
        owner
            .records()
            .stable_constant_fingerprint(value)
            .expect("sourced nominal type has a persistent fingerprint")
            .0
            .to_vec()
    }

    let same_source_a = aggregate_type_fingerprint([0x31; 32], "FirstName");
    let same_source_b = aggregate_type_fingerprint([0x31; 32], "SecondName");
    let different_source = aggregate_type_fingerprint([0x32; 32], "FirstName");

    assert_eq!(same_source_a, same_source_b);
    assert_ne!(same_source_a, different_source);
}

#[test]
fn records_constant_fingerprints_reject_session_handles_and_release_store_locks() {
    let owner = SemanticStoreOwner::new();
    let type_info = owner.intern_constant(ConstantValue::TypeInfo {
        owner: MetadataOwnerId(9),
        id: TypeInfoId::Interned(4),
    });
    let code = owner.intern_constant(ConstantValue::Code {
        owner: MetadataOwnerId(9),
        handle: CodeHandle {
            version: CodeTreeVersion(3),
            root: CodeNodeId(2),
        },
    });
    let code_node = owner.intern_constant(ConstantValue::CodeNode {
        owner: MetadataOwnerId(9),
        handle: CodeNodeHandle {
            version: CodeTreeVersion(3),
            node: CodeNodeId(5),
        },
    });
    let records = owner.records();

    assert_eq!(records.stable_constant_fingerprint(type_info), None);
    assert_eq!(records.stable_constant_fingerprint(code), None);
    assert_eq!(records.stable_constant_fingerprint(code_node), None);

    let retained = records
        .constant_record(code)
        .expect("records return an owned constant Arc");
    assert_eq!(
        owner.intern_constant(retained.as_ref().clone()),
        code,
        "retaining the value does not retain the live store lock"
    );
    assert_eq!(
        records.constant_record(code_node).as_deref(),
        Some(&ConstantValue::CodeNode {
            owner: MetadataOwnerId(9),
            handle: CodeNodeHandle {
                version: CodeTreeVersion(3),
                node: CodeNodeId(5),
            },
        }),
        "a second lookup can complete while the first Arc is retained"
    );
}
