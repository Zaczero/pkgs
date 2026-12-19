use jai_semantic_model::{
    AggregateCompositionOccurrence, AggregateKey, AggregateKind, AggregateMemberAccessPolicy,
    AggregateMemberId, AggregateMemberRecord, AggregateMemberSource, AggregateSourceId,
    EnumMemberBuilder, EnumMemberPublication, EnumValue, PrimitiveType, SourceDeclarationOwner,
    Type,
};

use super::{Bodies, Fixture, compiler_owned_enum_member};
use crate::machine::Machine;
use crate::machine::marshal::Answer;

#[test]
fn integer_reader_distinguishes_bool_from_byte() {
    let mut fixture = Fixture::new();
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let byte = fixture.primitive(PrimitiveType::U8);
    let image = fixture.image();
    let mut machine = Machine::new().unwrap();
    assert_eq!(machine.decode_int(&image, boolean, &[2]).unwrap(), 1);
    assert_eq!(machine.decode_int(&image, byte, &[2]).unwrap(), 2);
}

#[test]
fn ordinary_list_marshalling_does_not_require_a_message_allocator() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::S64);
    let ty = fixture.types.intern(Type::ResizableArray { element });
    let image = fixture.image();
    let mut machine = Machine::new().expect("machine");
    let size = machine.size_of(&image, ty).expect("list layout") as usize;
    let mut bytes = jai_memory::Representation::zeroed(size).unwrap();

    machine
        .encode_answer(
            &image,
            &Bodies::default(),
            ty,
            Answer::List(vec![Answer::Int(42)]),
            &mut bytes,
        )
        .expect("ordinary list does not need a message allocator");
    let mut message = jai_memory::Representation::zeroed(size).unwrap();
    assert!(
        machine
            .encode_message_answer(
                &image,
                &Bodies::default(),
                ty,
                Answer::List(vec![Answer::Int(42)]),
                &mut message,
            )
            .is_err(),
        "message publication must reject a missing allocator capability"
    );
}

#[test]
fn returned_string_array_reads_retain_their_world_and_completed_result() {
    use std::sync::Arc;

    use jai_jir::{FunctionBuilder, SignatureId, Terminator, ValueClass};

    use super::{key, signature};
    use crate::machine::{ExecutionArgument, Outcome};

    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let kinds = [
        ("fixed", Type::FixedArray {
            element: string,
            length: 2,
        }),
        ("view", Type::ArrayView { element: string }),
        ("resizable", Type::ResizableArray { element: string }),
    ];
    for (label, kind) in kinds {
        let ty = fixture.types.intern(kind);
        let image = fixture.image();
        let mut machine = Machine::new().unwrap();
        let size = machine.size_of(&image, ty).unwrap() as usize;
        let mut encoded = jai_memory::Representation::zeroed(size).unwrap();
        let mut bodies = Bodies::default();
        machine
            .encode_answer(
                &image,
                &bodies,
                ty,
                Answer::List(vec![
                    Answer::Text(b"FIRST".to_vec()),
                    Answer::Text(b"SECOND".to_vec()),
                ]),
                &mut encoded,
            )
            .unwrap();
        let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![ty], vec![ty]));
        let entry = builder.create_block();
        let value = builder
            .add_block_parameter(entry, ty, ValueClass::Runtime)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let Outcome::Returned(returned) = machine
            .run(
                bodies.execution_inputs(&image),
                &key(1),
                &[ExecutionArgument::encoded(encoded, &machine)],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("{label}: the original typed array must return");
        };
        let returned = Arc::new(returned);
        let projection = returned.projection(0).unwrap();
        drop(returned);
        let mut read = machine.prepare_string_array_read(projection).unwrap();
        let names = machine.advance_string_array_read(&mut read).unwrap();
        assert_eq!(
            names.as_ref(),
            [b"FIRST".to_vec(), b"SECOND".to_vec()],
            "{label}"
        );
        let again = machine.advance_string_array_read(&mut read).unwrap();
        assert!(Arc::ptr_eq(&names, &again), "{label}");
        let mut other = Machine::new().unwrap();
        let refused = other.advance_string_array_read(&mut read).unwrap_err();
        assert!(
            refused.message.contains("another execution world"),
            "{label}: {refused:?}"
        );
        let original = machine.advance_string_array_read(&mut read).unwrap();
        assert!(
            Arc::ptr_eq(&names, &original),
            "{label}: wrong-world refusal must preserve the original read"
        );
    }
}

#[test]
fn serde_enum_marshalling_uses_composed_member_names_and_values() {
    #[derive(Debug, PartialEq, serde::Deserialize)]
    enum Shade {
        #[serde(rename = "DARK")]
        Dark,
        #[serde(rename = "LIGHT")]
        Light,
    }

    let mut fixture = Fixture::new();
    let backing = fixture.primitive(PrimitiveType::U8);
    let dark = fixture.integer(3);
    let light = fixture.integer(9);
    let source_definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Base_Shade".into(),
        source_fingerprint: 0,
    });
    let source_member = compiler_owned_enum_member(source_definition, 0, "BRIGHT", light);
    let mut source_members = EnumMemberBuilder::new();
    source_members.push(source_member.clone()).unwrap();
    fixture
        .aggregates
        .get_mut(source_definition)
        .unwrap()
        .enum_members = EnumMemberPublication::complete(source_members);
    let definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Shade".into(),
        source_fingerprint: 0,
    });
    let destination_source =
        AggregateSourceId::new(u64::from(definition.0), jai_base::TextRange::new(0, 0));
    let mut enum_members = EnumMemberBuilder::new();
    enum_members
        .push(compiler_owned_enum_member(definition, 0, "DARK", dark))
        .unwrap();
    enum_members
        .push(AggregateMemberRecord::composed(
            AggregateMemberId {
                source: destination_source,
                range: jai_base::TextRange::new(0, 1),
                ordinal: 1,
            },
            "LIGHT".into(),
            source_member.source,
            source_member.identity,
            AggregateCompositionOccurrence {
                source: destination_source,
                owner: AggregateMemberSource {
                    logical: jai_semantic_model::DeclarationIdentityIssuer::new(
                        jai_base::SourceOwnerIdentity::Instance((
                            jai_base::UnitId(401),
                            jai_semantic_model::FileNamespaceId::Standalone {
                                unit: jai_base::UnitId(401),
                                file: jai_base::FileId(401),
                            },
                        )),
                        jai_base::FileId(401),
                    )
                    .issue()
                    .unwrap(),
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(401)),
                    file: jai_base::FileId(401),
                    revision: jai_base::SourceRevision(1),
                    declaration: SourceDeclarationOwner(401),
                    occurrence: None,
                },
                range: jai_base::TextRange::new(0, 1),
                ordinal: 0,
            },
            AggregateMemberAccessPolicy::CompilerOwned,
            Vec::new(),
            EnumValue { value: light },
        ))
        .unwrap();
    let aggregate = fixture.aggregates.get_mut(definition).unwrap();
    aggregate.underlying = Some(backing);
    aggregate.enum_members = EnumMemberPublication::complete(enum_members);
    let ty = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let image = fixture.image();
    let mut machine = Machine::new().expect("machine");
    let mut bytes = jai_memory::Representation::initialized(&[0]).unwrap();

    machine
        .encode_answer(
            &image,
            &Bodies::default(),
            ty,
            Answer::Text(b"LIGHT".to_vec()),
            &mut bytes,
        )
        .expect("encode enum name");
    assert_eq!(bytes.initialized_bytes(0..1).unwrap(), &[9]);

    let decoded: Shade = machine
        .decode_serde(&image, ty, bytes.initialized_bytes(0..1).unwrap())
        .expect("decode enum member");
    assert_eq!(decoded, Shade::Light);
}
