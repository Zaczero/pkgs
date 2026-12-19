use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{
    AggregateKey, AggregateKind, EnumMemberBuilder, EnumMemberPublication, UnionTag,
};
use num_bigint::BigInt;
use num_traits::ToPrimitive;

use super::*;

#[derive(Debug, PartialEq)]
enum NumberVisit {
    Signed64(i64),
    Unsigned64(u64),
    Signed128(i128),
    Unsigned128(u128),
}

struct NumberVisitor;

impl<'de> serde::de::Visitor<'de> for NumberVisitor {
    type Value = NumberVisit;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an integer")
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
        Ok(NumberVisit::Signed64(value))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        Ok(NumberVisit::Unsigned64(value))
    }

    fn visit_i128<E: serde::de::Error>(self, value: i128) -> Result<Self::Value, E> {
        Ok(NumberVisit::Signed128(value))
    }

    fn visit_u128<E: serde::de::Error>(self, value: u128) -> Result<Self::Value, E> {
        Ok(NumberVisit::Unsigned128(value))
    }
}

impl<'de> serde::Deserialize<'de> for NumberVisit {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(NumberVisitor)
    }
}

fn returned_integer(fixture: &mut Fixture, ty: TypeId, value: BigInt) -> (Vec<u8>, ConstantValue) {
    let constant = fixture.constants.intern(ConstantValue::Integer(value));
    let mut builder = FunctionBuilder::new(SignatureId(576), signature(Vec::new(), vec![ty]));
    let entry = builder.create_block();
    let place = builder.add_stack_place(ty, 16);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let value = builder.append_constant(entry, ty, constant, None).unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let loaded = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();

    let mut bodies = Bodies::default();
    bodies.functions.insert(key(576), builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let image = fixture.image();
    let super::super::Outcome::Returned(results) = machine
        .run(
            bodies.execution_inputs(&image),
            &key(576),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("integer did not return");
    };
    let value = machine
        .constant(
            &image,
            ty,
            results.bytes(0).unwrap(),
            &mut ConstantInterner::new(),
        )
        .unwrap()
        .expect("integer constant");
    (results.bytes(0).unwrap().to_vec(), value)
}

#[test]
fn signed_and_unsigned_results_preserve_every_width_boundary() {
    let cases = [
        (
            PrimitiveType::S8,
            BigInt::from(i8::MIN),
            i8::MIN.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S8,
            BigInt::from(i8::MAX),
            i8::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U8,
            BigInt::from(0u8),
            0u8.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U8,
            BigInt::from(u8::MAX),
            u8::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S16,
            BigInt::from(i16::MIN),
            i16::MIN.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S16,
            BigInt::from(i16::MAX),
            i16::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U16,
            BigInt::from(0u16),
            0u16.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U16,
            BigInt::from(u16::MAX),
            u16::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S32,
            BigInt::from(i32::MIN),
            i32::MIN.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S32,
            BigInt::from(i32::MAX),
            i32::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U32,
            BigInt::from(0u32),
            0u32.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U32,
            BigInt::from(u32::MAX),
            u32::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S64,
            BigInt::from(i64::MIN),
            i64::MIN.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S64,
            BigInt::from(i64::MAX),
            i64::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U64,
            BigInt::from(0u64),
            0u64.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U64,
            BigInt::from(u64::MAX),
            u64::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S128,
            BigInt::from(i128::MIN),
            i128::MIN.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S128,
            BigInt::from(i128::MAX),
            i128::MAX.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U128,
            BigInt::from(0u128),
            0u128.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U128,
            BigInt::from(u128::MAX),
            u128::MAX.to_le_bytes().to_vec(),
        ),
    ];
    for (primitive, expected, expected_bytes) in cases {
        let mut fixture = Fixture::new();
        let ty = fixture.primitive(primitive);
        let (bytes, value) = returned_integer(&mut fixture, ty, expected.clone());
        assert_eq!(bytes, expected_bytes, "{primitive:?} bytes");
        assert_eq!(
            value,
            ConstantValue::Integer(expected),
            "{primitive:?} semantic value"
        );
    }
}

#[test]
fn wide_results_preserve_upper_words_and_unsigned_top_bit() {
    let cases = [
        (
            PrimitiveType::U128,
            BigInt::from(1u8) << 80usize,
            0x1_0000_0000_0000_0000_0000u128.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::S128,
            -(BigInt::from(1u8) << 80usize) + BigInt::from(37),
            (-0x1_0000_0000_0000_0000_0000i128 + 37)
                .to_le_bytes()
                .to_vec(),
        ),
        (
            PrimitiveType::U128,
            BigInt::from(1u8) << 127usize,
            (1u128 << 127).to_le_bytes().to_vec(),
        ),
    ];
    for (primitive, expected, expected_bytes) in cases {
        let mut fixture = Fixture::new();
        let ty = fixture.primitive(primitive);
        let (bytes, value) = returned_integer(&mut fixture, ty, expected.clone());
        assert_eq!(bytes, expected_bytes, "{primitive:?} bytes");
        assert_eq!(
            value,
            ConstantValue::Integer(expected),
            "{primitive:?} value"
        );
    }

    let mut fixture = Fixture::new();
    let ty = fixture.types.intern(Type::UntypedInteger);
    let expected = BigInt::from(9223372036854775808u64);
    let bytes = 0x8000_0000_0000_0000u128.to_le_bytes();
    let mut machine = Machine::new().unwrap();
    let value = machine
        .constant(&fixture.image(), ty, &bytes, &mut ConstantInterner::new())
        .unwrap()
        .expect("untyped integer constant");
    assert_eq!(
        value,
        ConstantValue::Integer(expected),
        "untyped positive bit 63 semantic value"
    );
}

#[test]
fn serde_preserves_wide_values_and_rejects_narrowing() {
    let mut fixture = Fixture::new();
    let s128 = fixture.primitive(PrimitiveType::S128);
    let u128 = fixture.primitive(PrimitiveType::U128);
    let mut machine = Machine::new().unwrap();

    let signed = -0x1_0000_0000_0000_0000_0000i128 + 37;
    let decoded_signed: i128 = machine
        .decode_serde(&fixture.image(), s128, &signed.to_le_bytes())
        .unwrap();
    assert_eq!(decoded_signed, signed);

    let positive_signed = (1i128 << 80) + 37;
    let decoded_positive_signed: i128 = machine
        .decode_serde(&fixture.image(), s128, &positive_signed.to_le_bytes())
        .unwrap();
    assert_eq!(decoded_positive_signed, positive_signed);

    let unsigned = u128::MAX;
    let decoded_unsigned: u128 = machine
        .decode_serde(&fixture.image(), u128, &unsigned.to_le_bytes())
        .unwrap();
    assert_eq!(decoded_unsigned, unsigned);

    let unsigned_too_wide = machine
        .decode_serde::<u64>(&fixture.image(), u128, &unsigned.to_le_bytes())
        .unwrap_err();
    assert_eq!(
        unsigned_too_wide.message,
        "invalid type: integer `340282366920938463463374607431768211455` as u128, expected u64"
    );

    let signed_too_wide = machine
        .decode_serde::<i64>(&fixture.image(), s128, &(i128::MIN).to_le_bytes())
        .unwrap_err();
    assert_eq!(
        signed_too_wide.message,
        "invalid type: integer `-170141183460469231731687303715884105728` as i128, expected i64"
    );
}

#[test]
fn serde_keeps_small_integer_visitors_for_existing_fields() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let s128 = fixture.primitive(PrimitiveType::S128);
    let u128 = fixture.primitive(PrimitiveType::U128);
    let mut machine = Machine::new().unwrap();

    let signed_positive: NumberVisit = machine
        .decode_serde(&fixture.image(), s64, &37i64.to_le_bytes())
        .unwrap();
    let signed_negative: NumberVisit = machine
        .decode_serde(&fixture.image(), s64, &(-37i64).to_le_bytes())
        .unwrap();
    let signed_wide: NumberVisit = machine
        .decode_serde(&fixture.image(), s128, &((1i128 << 80) + 37).to_le_bytes())
        .unwrap();
    let unsigned_wide: NumberVisit = machine
        .decode_serde(&fixture.image(), u128, &((1u128 << 80) + 37).to_le_bytes())
        .unwrap();
    assert_eq!(signed_positive, NumberVisit::Unsigned64(37));
    assert_eq!(signed_negative, NumberVisit::Signed64(-37));
    assert_eq!(signed_wide, NumberVisit::Signed128((1i128 << 80) + 37));
    assert_eq!(unsigned_wide, NumberVisit::Unsigned128((1u128 << 80) + 37));
}

#[test]
fn signed_and_unsigned_128_bit_answers_encode_their_full_layout() {
    let mut fixture = Fixture::new();
    let s128 = fixture.primitive(PrimitiveType::S128);
    let u128 = fixture.primitive(PrimitiveType::U128);
    let image = fixture.image();
    let program = Bodies::default();
    let mut machine = Machine::new().unwrap();

    let signed = super::super::marshal::Answer::describe(&i128::MIN).unwrap();
    let mut signed_bytes = jai_memory::Representation::initialized(&[0; 16]).unwrap();
    machine
        .encode_answer(&image, &program, s128, signed, &mut signed_bytes)
        .unwrap();
    assert_eq!(
        signed_bytes.initialized_bytes(0..16).unwrap(),
        i128::MIN.to_le_bytes()
    );

    let unsigned = super::super::marshal::Answer::describe(&u128::MAX).unwrap();
    let mut unsigned_bytes = jai_memory::Representation::initialized(&[0; 16]).unwrap();
    machine
        .encode_answer(&image, &program, u128, unsigned, &mut unsigned_bytes)
        .unwrap();
    assert_eq!(
        unsigned_bytes.initialized_bytes(0..16).unwrap(),
        u128::MAX.to_le_bytes()
    );
}

#[test]
fn nested_aggregate_enum_and_tagged_union_publish_unsigned_high_values() {
    let mut fixture = Fixture::new();
    let u128 = fixture.primitive(PrimitiveType::U128);
    let s128 = fixture.primitive(PrimitiveType::S128);
    let high_tag = BigInt::from(1u8) << 127usize;
    let low_tag = BigInt::from(7u8);
    let high_tag_id = fixture
        .constants
        .intern(ConstantValue::Integer(high_tag.clone()));
    let low_tag_id = fixture
        .constants
        .intern(ConstantValue::Integer(low_tag.clone()));

    let kind_definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Wide_Result_Kind".into(),
        source_fingerprint: 57601,
    });
    fixture
        .aggregates
        .get_mut(kind_definition)
        .unwrap()
        .underlying = Some(u128);
    {
        let definition = fixture.aggregates.get_mut(kind_definition).unwrap();
        definition.source_complete = true;
        let mut enum_members = EnumMemberBuilder::new();
        enum_members
            .push(compiler_owned_enum_member(
                kind_definition,
                0,
                "HIGH",
                high_tag_id,
            ))
            .unwrap();
        enum_members
            .push(compiler_owned_enum_member(
                kind_definition,
                1,
                "LOW",
                low_tag_id,
            ))
            .unwrap();
        definition.enum_members = EnumMemberPublication::complete(enum_members);
    }
    let kind = fixture.types.intern(Type::Aggregate {
        definition: kind_definition,
        arguments: Vec::new(),
    });

    let union_definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Wide_Result_Payload".into(),
        source_fingerprint: 57602,
    });
    {
        let definition = fixture.aggregates.get_mut(union_definition).unwrap();
        definition.source_complete = true;
        definition.union_tag = Some(UnionTag {
            name: "kind".into(),
            ty: kind,
            default: Some(low_tag_id).into(),
            inferred: false,
        });
        definition.publish_test_fields(vec![
            (
                "high_payload".into(),
                jai_semantic_model::FieldSpec {
                    ty: jai_semantic_model::FieldTypeSpec::Known(u128),
                    initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
                    union_tag: Some(high_tag_id).into(),
                    layout: jai_semantic_model::AggregateMemberLayout {
                        alignment: None,
                        placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                    },
                    exposure: jai_semantic_model::AggregateMemberExposure::Direct,
                },
                Vec::new(),
            ),
            (
                "low_payload".into(),
                jai_semantic_model::FieldSpec {
                    ty: jai_semantic_model::FieldTypeSpec::Known(u128),
                    initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
                    union_tag: Some(low_tag_id).into(),
                    layout: jai_semantic_model::AggregateMemberLayout {
                        alignment: None,
                        placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                    },
                    exposure: jai_semantic_model::AggregateMemberExposure::Direct,
                },
                Vec::new(),
            ),
        ]);
    }
    let union = fixture.types.intern(Type::Aggregate {
        definition: union_definition,
        arguments: Vec::new(),
    });

    let record_definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Wide_Result_Record".into(),
        source_fingerprint: 57603,
    });
    {
        let definition = fixture.aggregates.get_mut(record_definition).unwrap();
        definition.source_complete = true;
        definition.publish_test_fields(vec![
            (
                "unsigned".into(),
                jai_semantic_model::test_fixtures::default_field(u128),
                Vec::new(),
            ),
            (
                "signed".into(),
                jai_semantic_model::test_fixtures::default_field(s128),
                Vec::new(),
            ),
            (
                "kind".into(),
                jai_semantic_model::test_fixtures::default_field(kind),
                Vec::new(),
            ),
            (
                "payload".into(),
                jai_semantic_model::test_fixtures::default_field(union),
                Vec::new(),
            ),
        ]);
    }
    let record = fixture.types.intern(Type::Aggregate {
        definition: record_definition,
        arguments: Vec::new(),
    });

    let unsigned = (BigInt::from(1u8) << 80usize) + BigInt::from(37);
    let signed = -(BigInt::from(1u8) << 80usize) + BigInt::from(37);
    let payload = (1u128 << 80) + 91;
    let mut machine = Machine::new().unwrap();
    let image = fixture.image();
    let mut bytes =
        jai_memory::Representation::zeroed(machine.size_of(&image, record).unwrap() as usize)
            .unwrap();
    machine
        .encode_answer(
            &image,
            &Bodies::default(),
            record,
            super::super::marshal::record([
                (
                    "unsigned",
                    super::super::marshal::Answer::Int(unsigned.to_u128().unwrap() as i128),
                ),
                (
                    "signed",
                    super::super::marshal::Answer::Int(signed.to_i128().unwrap()),
                ),
                (
                    "kind",
                    super::super::marshal::Answer::Text(b"HIGH".to_vec()),
                ),
                (
                    "payload",
                    super::super::marshal::record([
                        (
                            "kind",
                            super::super::marshal::Answer::Text(b"HIGH".to_vec()),
                        ),
                        (
                            "high_payload",
                            super::super::marshal::Answer::Int(payload as i128),
                        ),
                    ]),
                ),
            ]),
            &mut bytes,
        )
        .unwrap();

    let mut published = fixture.constants.clone();
    let value = machine
        .constant(
            &image,
            record,
            bytes.initialized_bytes(0..bytes.len()).unwrap(),
            &mut published,
        )
        .unwrap()
        .expect("aggregate contains only constants");
    let unsigned_id = published.intern(ConstantValue::Integer(unsigned));
    let signed_id = published.intern(ConstantValue::Integer(signed));
    let kind_id = published.intern(ConstantValue::Integer(high_tag));
    let payload_value_id = published.intern(ConstantValue::Integer(BigInt::from(payload)));
    let union_id = published.intern(ConstantValue::Aggregate {
        ty: union,
        fields: vec![
            (Some("kind".into()), kind_id),
            (Some("high_payload".into()), payload_value_id),
        ],
    });
    let expected = ConstantValue::Aggregate {
        ty: record,
        fields: vec![
            (Some("unsigned".into()), unsigned_id),
            (Some("signed".into()), signed_id),
            (Some("kind".into()), kind_id),
            (Some("payload".into()), union_id),
        ],
    };
    assert_eq!(value, expected);
}
