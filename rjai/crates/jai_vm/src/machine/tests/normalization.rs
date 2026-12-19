use jai_memory::Representation;
use jai_semantic_model::{
    FloatWidth, IntegerRepresentation, ReferenceValueKey, StorageKeyRun, StorageValueKey,
};

use super::super::{
    ExecutionArgument, MachineValue, Outcome, ScalarRepresentation, ValueNormalizationAction,
};
use super::*;

fn integer(bits: u16, signed: bool) -> ScalarRepresentation {
    ScalarRepresentation::Integer(IntegerRepresentation { bits, signed })
}

fn storage(argument: &ExecutionArgument) -> StorageValueKey<ReferenceValueKey> {
    argument
        .try_storage_key(|reference| reference.value_key().ok_or(()))
        .unwrap()
}

fn returned_constant(
    fixture: &mut Fixture,
    machine: &mut Machine,
    ty: TypeId,
    value: ConstantValue,
) -> ExecutionArgument {
    let constant = fixture.constants.intern(value);
    let mut builder = FunctionBuilder::new(SignatureId(961), signature(Vec::new(), vec![ty]));
    builder.set_runtime(false);
    let block = builder.create_block();
    let value = builder.append_constant(block, ty, constant, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let entry = key(961);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(entry.clone(), builder.finish().unwrap());
    let returned = match machine
        .run(
            bodies.execution_inputs(&fixture.image()),
            &entry,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    {
        Outcome::Returned(returned) => returned,
        _ => panic!("the constant function must return"),
    };
    ExecutionArgument::returned(MachineValue::new(std::sync::Arc::new(returned), 0).unwrap())
}

#[test]
fn folded_and_returned_values_share_numeric_normalization_after_narrowing() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut machine = Machine::new().unwrap();
    let value = ConstantValue::Integer(79.into());
    let folded = machine
        .argument(
            &fixture.image(),
            &Bodies::default().execution_inputs(&fixture.image()),
            s64,
            &value,
        )
        .unwrap();
    let returned = returned_constant(&mut fixture, &mut machine, s64, value);
    let action = ValueNormalizationAction::Numeric {
        source: integer(64, true),
        target: integer(8, true),
        checked: true,
    };
    let folded = folded.normalize(&action).unwrap();
    let returned = returned.normalize(&action).unwrap();
    assert_eq!(storage(&folded), storage(&returned));
    assert_eq!(storage(&folded).runs(), &[StorageKeyRun::Bytes(vec![79])]);
    assert_eq!(
        returned.scalar_constant(integer(8, true)).unwrap(),
        Some(ConstantValue::Integer(79.into())),
    );
    let changed = ExecutionArgument::scalar(&80i64.to_le_bytes())
        .unwrap()
        .normalize(&action)
        .unwrap();
    assert_ne!(storage(&folded), storage(&changed));
}

#[test]
fn folded_scalar_admission_uses_executable_encoding_without_a_machine() {
    let mut fixture = Fixture::new();
    let cases = [
        (
            "negative integer",
            ConstantValue::Integer((-79).into()),
            PrimitiveType::S16,
            integer(16, true),
            (-79i16).to_le_bytes().to_vec(),
        ),
        (
            "integer to float",
            ConstantValue::Integer(79.into()),
            PrimitiveType::F32,
            ScalarRepresentation::Float(FloatWidth::F32),
            79f32.to_le_bytes().to_vec(),
        ),
        (
            "true",
            ConstantValue::Bool(true),
            PrimitiveType::Bool,
            ScalarRepresentation::Bool,
            vec![1],
        ),
        (
            "character",
            ConstantValue::Character(0x10AB),
            PrimitiveType::U32,
            integer(32, false),
            0x10ABu32.to_le_bytes().to_vec(),
        ),
        (
            "direct float32 rounding",
            ConstantValue::Float(jai_semantic_model::FloatLiteral {
                lexeme: "1.0000000596046447753906250000000000001".into(),
                kind: jai_parse::NumberKind::DecimalFloat,
            }),
            PrimitiveType::F32,
            ScalarRepresentation::Float(FloatWidth::F32),
            0x3F800001u32.to_le_bytes().to_vec(),
        ),
        (
            "negative zero",
            ConstantValue::Float(jai_semantic_model::FloatLiteral {
                lexeme: "-0.0".into(),
                kind: jai_parse::NumberKind::DecimalFloat,
            }),
            PrimitiveType::F64,
            ScalarRepresentation::Float(FloatWidth::F64),
            0x8000000000000000u64.to_le_bytes().to_vec(),
        ),
    ];
    let mut machine = Machine::new().unwrap();
    for (name, value, primitive, target, expected) in cases {
        let ty = fixture.primitive(primitive);
        let admitted = ExecutionArgument::folded_scalar(&value, target)
            .unwrap()
            .expect("represented scalar");
        assert_eq!(
            storage(&admitted).runs(),
            &[StorageKeyRun::Bytes(expected)],
            "{name}",
        );
        let encoded = machine
            .argument(
                &fixture.image(),
                &Bodies::default().execution_inputs(&fixture.image()),
                ty,
                &value,
            )
            .unwrap();
        let returned = returned_constant(&mut fixture, &mut machine, ty, value);
        assert_eq!(storage(&admitted), storage(&encoded), "{name}");
        assert_eq!(storage(&admitted), storage(&returned), "{name}");
    }
    assert!(
        ExecutionArgument::folded_scalar(
            &ConstantValue::String(b"requires original backing".to_vec()),
            integer(64, false),
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn normalized_scalar_projections_preserve_width_signedness_and_float_bits() {
    for (name, bytes, shape, expected) in [
        (
            "signed byte",
            vec![0xFE],
            integer(8, true),
            ConstantValue::Integer((-2).into()),
        ),
        (
            "unsigned byte",
            vec![0xFE],
            integer(8, false),
            ConstantValue::Integer(254.into()),
        ),
        (
            "signed 128-bit minimum",
            i128::MIN.to_le_bytes().to_vec(),
            integer(128, true),
            ConstantValue::Integer(i128::MIN.into()),
        ),
        (
            "unsigned 128-bit maximum",
            u128::MAX.to_le_bytes().to_vec(),
            integer(128, false),
            ConstantValue::Integer(u128::MAX.into()),
        ),
        (
            "noncanonical true byte",
            vec![2],
            ScalarRepresentation::Bool,
            ConstantValue::Bool(true),
        ),
    ] {
        let argument = ExecutionArgument::scalar(&bytes).unwrap();
        assert_eq!(
            argument.scalar_constant(shape).unwrap(),
            Some(expected),
            "{name}"
        );
        assert_eq!(
            storage(&argument).runs(),
            &[StorageKeyRun::Bytes(bytes)],
            "{name}"
        );
    }
    for (name, bits) in [
        (
            "negative zero",
            jai_semantic_model::FloatBits::F64(0x8000_0000_0000_0000),
        ),
        (
            "float32 NaN payload",
            jai_semantic_model::FloatBits::F32(0x7FC0_0041),
        ),
        (
            "float64 NaN payload",
            jai_semantic_model::FloatBits::F64(0x7FF8_0000_0000_0073),
        ),
    ] {
        let (bytes, width) = match bits {
            jai_semantic_model::FloatBits::F32(bits) => {
                (bits.to_le_bytes().to_vec(), FloatWidth::F32)
            },
            jai_semantic_model::FloatBits::F64(bits) => {
                (bits.to_le_bytes().to_vec(), FloatWidth::F64)
            },
        };
        let argument = ExecutionArgument::scalar(&bytes).unwrap();
        let Some(ConstantValue::Float(projected)) = argument
            .scalar_constant(ScalarRepresentation::Float(width))
            .unwrap()
        else {
            panic!("{name}: normalized float has no scalar facet");
        };
        assert_eq!(projected.bits_at_width(width).unwrap(), bits, "{name}");
    }
}

#[test]
fn scalar_projection_does_not_reduce_reference_storage_to_address_bits() {
    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let mut machine = Machine::new().unwrap();
    let value = machine
        .argument(
            &fixture.image(),
            &Bodies::default().execution_inputs(&fixture.image()),
            string,
            &ConstantValue::String(b"reference storage".to_vec()),
        )
        .unwrap()
        .normalize(&ValueNormalizationAction::Project(8..16))
        .unwrap();
    assert!(!storage(&value).references().is_empty());
    assert_eq!(value.scalar_constant(integer(64, false)).unwrap(), None);
    let expected = storage(&value);
    let captured = value.capture_storage().unwrap();
    assert_eq!(captured.snapshot().references().len(), 1);
    drop(value);
    drop(machine);
    assert_eq!(
        captured
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap(),
        expected,
    );
    assert_eq!(storage(captured.source()), expected);
    assert_eq!(
        captured
            .source()
            .scalar_constant(integer(64, false))
            .unwrap(),
        None,
    );
    let uninitialized = Representation::<ReferenceValueKey>::uninitialized(1).unwrap();
    let argument = ExecutionArgument::copy_reference_free(&uninitialized).unwrap();
    assert!(argument.scalar_constant(integer(8, false)).is_err());
}

#[test]
fn pure_numeric_conversion_matches_checked_width_and_float_contracts() {
    let cases = [
        (
            "signed widening",
            vec![0xFE],
            integer(8, true),
            integer(32, true),
            (-2i32).to_le_bytes().to_vec(),
        ),
        (
            "unsigned widening",
            vec![0xFE],
            integer(8, false),
            integer(32, true),
            254i32.to_le_bytes().to_vec(),
        ),
        (
            "integer to float",
            79i32.to_le_bytes().to_vec(),
            integer(32, true),
            ScalarRepresentation::Float(FloatWidth::F32),
            79f32.to_le_bytes().to_vec(),
        ),
        (
            "float to integer",
            (-7.75f64).to_le_bytes().to_vec(),
            ScalarRepresentation::Float(FloatWidth::F64),
            integer(32, true),
            (-7i32).to_le_bytes().to_vec(),
        ),
        (
            "unsigned 128-bit integer to float",
            u128::MAX.to_le_bytes().to_vec(),
            integer(128, false),
            ScalarRepresentation::Float(FloatWidth::F64),
            0x47F0_0000_0000_0000u64.to_le_bytes().to_vec(),
        ),
        (
            "float narrowing",
            1.5f64.to_le_bytes().to_vec(),
            ScalarRepresentation::Float(FloatWidth::F64),
            ScalarRepresentation::Float(FloatWidth::F32),
            0x3FC0_0000u32.to_le_bytes().to_vec(),
        ),
        (
            "negative zero widening",
            0x8000_0000u32.to_le_bytes().to_vec(),
            ScalarRepresentation::Float(FloatWidth::F32),
            ScalarRepresentation::Float(FloatWidth::F64),
            0x8000_0000_0000_0000u64.to_le_bytes().to_vec(),
        ),
        (
            "negative zero to bool",
            0x8000_0000u32.to_le_bytes().to_vec(),
            ScalarRepresentation::Float(FloatWidth::F32),
            ScalarRepresentation::Bool,
            vec![0],
        ),
        (
            "unusual bool to integer",
            vec![0xFE],
            ScalarRepresentation::Bool,
            integer(32, false),
            1u32.to_le_bytes().to_vec(),
        ),
        (
            "unusual bool to float",
            vec![2],
            ScalarRepresentation::Bool,
            ScalarRepresentation::Float(FloatWidth::F32),
            1f32.to_le_bytes().to_vec(),
        ),
        (
            "unusual bool to bool",
            vec![2],
            ScalarRepresentation::Bool,
            ScalarRepresentation::Bool,
            vec![1],
        ),
    ];
    for (name, bytes, source, target, expected) in cases {
        let normalized = ExecutionArgument::scalar(&bytes)
            .unwrap()
            .normalize(&ValueNormalizationAction::Numeric {
                source,
                target,
                checked: true,
            })
            .unwrap();
        assert_eq!(
            normalized
                .representation()
                .initialized_bytes(0..expected.len())
                .unwrap(),
            expected,
            "{name}",
        );
    }
    let original = ExecutionArgument::scalar(&128i64.to_le_bytes()).unwrap();
    let fault = original
        .normalize(&ValueNormalizationAction::Numeric {
            source: integer(64, true),
            target: integer(8, true),
            checked: true,
        })
        .expect_err("128 does not fit s8");
    assert_eq!(
        fault.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CastBounds),
    );
    assert_eq!(
        original.representation().initialized_bytes(0..8).unwrap(),
        128i64.to_le_bytes(),
    );
}

#[test]
fn identity_and_same_width_float_normalization_preserve_observable_bits() {
    for bits in [0u32, 0x8000_0000, 0x7FC0_0037, 0x7FC0_0079] {
        let original = ExecutionArgument::scalar(&bits.to_le_bytes()).unwrap();
        for action in [
            ValueNormalizationAction::Copy,
            ValueNormalizationAction::Numeric {
                source: ScalarRepresentation::Float(FloatWidth::F32),
                target: ScalarRepresentation::Float(FloatWidth::F32),
                checked: true,
            },
        ] {
            let normalized = original.normalize(&action).unwrap();
            assert_eq!(storage(&normalized).runs(), &[StorageKeyRun::Bytes(
                bits.to_le_bytes().to_vec()
            )],);
        }
    }
    let original = ExecutionArgument::scalar(&[0xFE]).unwrap();
    assert_eq!(
        storage(&original.normalize(&ValueNormalizationAction::Copy).unwrap()).runs(),
        &[StorageKeyRun::Bytes(vec![0xFE])],
    );
}

#[test]
fn projection_normalization_preserves_padding_fragments_and_original_custody() {
    let machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(8, 16).unwrap();
    let reference = allocation.clone().into_representation();
    let mut joined = Representation::uninitialized(12).unwrap();
    drop(joined.write_initialized(0..1, &[7]).unwrap());
    drop(joined.replace(1..5, &reference, 0..4).unwrap());
    drop(joined.replace(7..11, &reference, 4..8).unwrap());
    drop(joined.write_initialized(11..12, &[9]).unwrap());
    let mut split = joined.project(0..12).unwrap();
    let mut independent = Representation::uninitialized(8).unwrap();
    drop(
        independent
            .write_reference(
                0..8,
                &allocation.address().to_le_bytes(),
                super::super::ReferenceInterpretation::Storage(allocation.reference.clone()),
            )
            .unwrap(),
    );
    drop(split.replace(7..11, &independent, 4..8).unwrap());
    drop(reference);
    drop(independent);
    let joined = ExecutionArgument::encoded(joined, &machine);
    let split = ExecutionArgument::encoded(split, &machine);
    let action = ValueNormalizationAction::Project(1..11);
    let projected = joined.normalize(&action).unwrap();
    let split_projected = split.normalize(&action).unwrap();
    let expected = storage(&joined).project(1..11).unwrap();
    assert_eq!(storage(&projected), expected);
    assert_ne!(storage(&projected), storage(&split_projected));
    assert!(matches!(
        expected.runs()[1],
        StorageKeyRun::Uninitialized(2)
    ));
    assert!(projected.belongs_to(&machine));
    let other = Machine::new().unwrap();
    assert!(!projected.belongs_to(&other));
    let domain = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    drop(joined);
    drop(split);
    drop(split_projected);
    drop(allocation);
    drop(machine);
    assert!(domain.upgrade().is_some());
    assert_eq!(storage(&projected), expected);
    drop(projected);
    assert!(domain.upgrade().is_none());
}
