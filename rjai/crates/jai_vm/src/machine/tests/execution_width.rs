//! Certified typed-JIR controls for integer-width execution operations.

use jai_jir::{JirCapabilitySet, TypedConstantEnvironment, VerifyConstantReason, VerifyErrorKind};
use jai_semantic_model::{
    AggregateKey, AggregateKind, EnumMemberBuilder, EnumMemberPublication, FloatBits,
    MemberProductBuilder,
};
use num_bigint::BigInt;
use num_traits::ToPrimitive;

use super::*;

const INTEGER_TYPES: [PrimitiveType; 10] = [
    PrimitiveType::S8,
    PrimitiveType::U8,
    PrimitiveType::S16,
    PrimitiveType::U16,
    PrimitiveType::S32,
    PrimitiveType::U32,
    PrimitiveType::S64,
    PrimitiveType::U64,
    PrimitiveType::S128,
    PrimitiveType::U128,
];

enum Operation {
    Cast(TypeId, CastKind),
    Compare(CompareOp),
    Binary(BinaryOp, OverflowMode),
}

fn domain(primitive: PrimitiveType) -> (u16, bool, BigInt, BigInt) {
    let representation = primitive
        .integer_representation(&TargetSpec::linux_x86_64())
        .unwrap();
    let bits = representation.bits;
    let signed = representation.signed;
    let maximum = if signed {
        (BigInt::from(1u8) << usize::from(bits - 1)) - 1
    } else {
        (BigInt::from(1u8) << usize::from(bits)) - 1
    };
    let minimum = if signed {
        -(BigInt::from(1u8) << usize::from(bits - 1))
    } else {
        BigInt::from(0u8)
    };
    (bits, signed, minimum, maximum)
}

fn function(
    fixture: &mut Fixture,
    input: TypeId,
    result: TypeId,
    operands: &[BigInt],
    operation: Operation,
) -> Function {
    let mut builder = FunctionBuilder::new(
        SignatureId(582),
        signature(
            Vec::new(),
            [vec![result], vec![input; operands.len()]].concat(),
        ),
    );
    builder.set_runtime(false);
    let block = builder.create_block();
    let values = operands
        .iter()
        .map(|value| {
            let constant = fixture
                .constants
                .intern(ConstantValue::Integer(value.clone()));
            builder
                .append_constant(block, input, constant, None)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let answer = match operation {
        Operation::Cast(to, kind) => builder
            .append_cast(block, to, values[0], kind, None)
            .unwrap(),
        Operation::Compare(op) => builder
            .append_compare(block, result, values[0], values[1], op, None)
            .unwrap(),
        Operation::Binary(op, overflow) => builder
            .append_binary(block, result, values[0], values[1], op, overflow, None)
            .unwrap(),
    };
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: [vec![answer], values].concat(),
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn mixed_shift_function(
    fixture: &mut Fixture,
    left_type: PrimitiveType,
    count_type: PrimitiveType,
    left: BigInt,
    count: BigInt,
    op: BinaryOp,
) -> Function {
    let left_type = fixture.primitive(left_type);
    let count_type = fixture.primitive(count_type);
    let signature = signature(Vec::new(), vec![left_type, left_type, count_type]);
    let mut builder = FunctionBuilder::new(SignatureId(583), signature);
    builder.set_runtime(false);
    let block = builder.create_block();
    let left_constant = fixture.constants.intern(ConstantValue::Integer(left));
    let count_constant = fixture.constants.intern(ConstantValue::Integer(count));
    let lhs = builder
        .append_constant(block, left_type, left_constant, None)
        .unwrap();
    let rhs = builder
        .append_constant(block, count_type, count_constant, None)
        .unwrap();
    let result = builder
        .append_binary(block, left_type, lhs, rhs, op, OverflowMode::Wrapping, None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![result, lhs, rhs],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn integer_cast(
    source: PrimitiveType,
    target: PrimitiveType,
    value: BigInt,
    kind: CastKind,
) -> Result<Vec<Vec<u8>>, super::super::Fault> {
    let mut fixture = Fixture::new();
    let bits = domain(source).0;
    let source = fixture.primitive(source);
    let target = fixture.primitive(target);
    let function = function(
        &mut fixture,
        source,
        target,
        std::slice::from_ref(&value),
        Operation::Cast(target, kind),
    );
    let returned = execute(&fixture, function);
    if let Ok(values) = &returned {
        assert_eq!(
            values[1],
            integer_bytes(&value, bits),
            "integer cast source bytes"
        );
    }
    returned
}

fn float_cast(
    source: FloatBits,
    target: PrimitiveType,
    kind: CastKind,
) -> Result<(Vec<Vec<u8>>, Vec<u8>), super::super::Fault> {
    let mut fixture = Fixture::new();
    let source_type = fixture.primitive(match source {
        FloatBits::F32(_) => PrimitiveType::F32,
        FloatBits::F64(_) => PrimitiveType::F64,
    });
    let target = fixture.primitive(target);
    let constant = fixture.constants.intern(ConstantValue::Float(
        jai_semantic_model::FloatLiteral::from_bit_pattern(source),
    ));
    let mut builder = FunctionBuilder::new(
        SignatureId(584),
        signature(Vec::new(), vec![target, source_type]),
    );
    builder.set_runtime(false);
    let block = builder.create_block();
    let input = builder
        .append_constant(block, source_type, constant, None)
        .unwrap();
    let result = builder
        .append_cast(block, target, input, kind, None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![result, input],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let bits = match source {
        FloatBits::F32(bits) => bits.to_le_bytes().to_vec(),
        FloatBits::F64(bits) => bits.to_le_bytes().to_vec(),
    };
    let returned = execute(&fixture, function)?;
    Ok((returned, bits))
}

#[test]
fn untyped_float_constants_execute_without_a_source_storage_layout() {
    for bits in [0x3FB9_9999_9999_999A, 0x8000_0000_0000_0000] {
        let mut fixture = Fixture::new();
        let untyped = fixture.types.intern(Type::UntypedFloat);
        let f64_type = fixture.primitive(PrimitiveType::F64);
        let constant = fixture.constants.intern(ConstantValue::Float(
            jai_semantic_model::FloatLiteral::from_bit_pattern(FloatBits::F64(bits)),
        ));
        let mut builder =
            FunctionBuilder::new(SignatureId(582), signature(Vec::new(), vec![f64_type]));
        builder.set_runtime(false);
        let block = builder.create_block();
        let input = builder
            .append_constant(block, untyped, constant, None)
            .unwrap();
        let result = builder
            .append_cast(block, f64_type, input, CastKind::Numeric, None)
            .unwrap();
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        let values = execute(&fixture, builder.finish().unwrap()).unwrap();
        assert_eq!(values[0], bits.to_le_bytes());
    }
}

fn assert_cast_bounds(error: super::super::Fault, message: &str) {
    assert_eq!(
        error.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CastBounds),
        "{error:?}"
    );
    assert_eq!(error.message, message);
}

fn execute(fixture: &Fixture, function: Function) -> Result<Vec<Vec<u8>>, super::super::Fault> {
    execute_with_mode(fixture, function, jai_engine::RuntimeCheckMode::FATAL)
}

fn execute_with_mode(
    fixture: &Fixture,
    function: Function,
    mode: jai_engine::RuntimeCheckMode,
) -> Result<Vec<Vec<u8>>, super::super::Fault> {
    execute_on(&mut Machine::new().unwrap(), fixture, function, mode)
}

fn execute_on(
    machine: &mut Machine,
    fixture: &Fixture,
    function: Function,
    mode: jai_engine::RuntimeCheckMode,
) -> Result<Vec<Vec<u8>>, super::super::Fault> {
    let environment = TypedConstantEnvironment::new(
        &fixture.constants,
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        None,
    );
    environment
        .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
        .unwrap_or_else(|errors| panic!("ADMISSION FAILED: {errors:#?}"));
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(582), function);
    match machine.run(
        bodies.execution_inputs(&fixture.image()),
        &key(582),
        &[],
        None,
        mode,
    )? {
        super::super::Outcome::Returned(values) => values
            .iter()
            .map(|value| value.map(<[u8]>::to_vec))
            .collect(),
        _ => panic!("unexpected non-returning machine outcome"),
    }
}

fn integer_bytes(value: &BigInt, bits: u16) -> Vec<u8> {
    let modulus = BigInt::from(1u8) << usize::from(bits);
    let normalized = if value < &BigInt::from(0) {
        value + &modulus
    } else {
        value.clone()
    };
    let (_, mut bytes) = normalized.to_bytes_le();
    bytes.resize(usize::from(bits / 8), 0);
    bytes
}

fn check(
    label: &str,
    bits: u16,
    operands: &[BigInt],
    result: Result<Vec<Vec<u8>>, super::super::Fault>,
    expected: &[u8],
    failures: &mut Vec<String>,
) {
    let returned = match result {
        Ok(values) => values,
        Err(error) => {
            failures.push(format!("{label}: fault: {}", error.message));
            return;
        },
    };
    for (source, bytes) in operands.iter().zip(&returned[1..]) {
        assert_eq!(*bytes, integer_bytes(source, bits), "{label}: source bytes");
    }
    if returned[0] != expected {
        failures.push(format!(
            "{label}: got {:02x?}, expected {expected:02x?}",
            returned[0]
        ));
    }
}

#[test]
fn truthiness_all_widths_and_upper_words() {
    let mut failures = Vec::new();
    for primitive in INTEGER_TYPES {
        let (bits, signed, minimum, maximum) = domain(primitive);
        let mut values = vec![BigInt::from(0), BigInt::from(1), maximum];
        if signed {
            values.push(minimum);
        }
        if bits == 128 {
            values.push(BigInt::from(1u8) << 80usize);
        }
        for value in values {
            let mut fixture = Fixture::new();
            let input = fixture.primitive(primitive);
            let result = fixture.primitive(PrimitiveType::Bool);
            let function = function(
                &mut fixture,
                input,
                result,
                std::slice::from_ref(&value),
                Operation::Cast(result, CastKind::Explicit),
            );
            let expected = [u8::from(value != BigInt::from(0))];
            check(
                &format!("{primitive:?} truth({value})"),
                bits,
                &[value],
                execute(&fixture, function),
                &expected,
                &mut failures,
            );
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn distinct_unsigned_128_truth_uses_the_underlying_width() {
    let mut fixture = Fixture::new();
    let u128 = fixture.primitive(PrimitiveType::U128);
    let bool_ty = fixture.primitive(PrimitiveType::Bool);
    let distinct = fixture.types.intern(Type::Distinct {
        name: "Distinct_U128".into(),
        nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
        underlying: u128,
        variant_flags: Type::DISTINCT_VARIANT,
    });
    let value = BigInt::from(1u8) << 80usize;
    let truth_function = function(
        &mut fixture,
        distinct,
        bool_ty,
        std::slice::from_ref(&value),
        Operation::Cast(bool_ty, CastKind::Explicit),
    );
    let result = execute(&fixture, truth_function).unwrap();
    assert_eq!(result[0], [1]);
    assert_eq!(result[1], integer_bytes(&value, 128));

    let maximum = BigInt::from(u128::MAX);
    let identity_function = function(
        &mut fixture,
        distinct,
        distinct,
        std::slice::from_ref(&maximum),
        Operation::Cast(distinct, CastKind::Explicit),
    );
    let result = execute(&fixture, identity_function).unwrap();
    assert_eq!(result[0], u128::MAX.to_le_bytes());
    assert_eq!(result[1], u128::MAX.to_le_bytes());
}

#[test]
fn enum_unsigned_128_comparison_and_float_conversion_use_underlying_width() {
    let mut fixture = Fixture::new();
    let u128 = fixture.primitive(PrimitiveType::U128);
    let bool_ty = fixture.primitive(PrimitiveType::Bool);
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let enum_value = BigInt::from(u128::MAX);
    let enum_constant = fixture
        .constants
        .intern(ConstantValue::Integer(enum_value.clone()));
    let enum_definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Wide_U128_Enum".into(),
        source_fingerprint: 58201,
    });
    {
        let definition = fixture.aggregates.get_mut(enum_definition).unwrap();
        definition.underlying = Some(u128);
        definition.source_complete = true;
        definition.set_associated_declarations(MemberProductBuilder::new().finish());
        definition.interface_requirements =
            jai_semantic_model::InterfaceMemberPublication::Complete(
                MemberProductBuilder::new().finish(),
            );
        let mut enum_members = EnumMemberBuilder::new();
        enum_members
            .push(compiler_owned_enum_member(
                enum_definition,
                0,
                "MAX",
                enum_constant,
            ))
            .unwrap();
        definition.enum_members = EnumMemberPublication::complete(enum_members);
    }
    let enumeration = fixture.types.intern(Type::Aggregate {
        definition: enum_definition,
        arguments: Vec::new(),
    });

    let compare_operands = [enum_value.clone(), BigInt::from(0)];
    let compare = function(
        &mut fixture,
        enumeration,
        bool_ty,
        &compare_operands,
        Operation::Compare(CompareOp::Greater),
    );
    let result = execute(&fixture, compare).unwrap();
    assert_eq!(result[0], [1]);
    assert_eq!(result[1], integer_bytes(&enum_value, 128));
    assert_eq!(result[2], 0u128.to_le_bytes());

    let convert = function(
        &mut fixture,
        enumeration,
        f64_ty,
        &[enum_value],
        Operation::Cast(f64_ty, CastKind::Explicit),
    );
    let result = execute(&fixture, convert).unwrap();
    assert_eq!(result[0], (u128::MAX as f64).to_le_bytes());
}

#[test]
fn pointer_truth_preserves_the_existing_64_bit_contract() {
    let mut fixture = Fixture::new();
    let u64_ty = fixture.primitive(PrimitiveType::U64);
    let bool_ty = fixture.primitive(PrimitiveType::Bool);
    let void = fixture.primitive(PrimitiveType::Void);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    for value in [0u64, 0x8000_0000_0000_0000, u64::MAX] {
        let constant = fixture
            .constants
            .intern(ConstantValue::Integer(BigInt::from(value)));
        let mut builder = FunctionBuilder::new(
            SignatureId(585),
            signature(Vec::new(), vec![bool_ty, u64_ty]),
        );
        builder.set_runtime(false);
        let block = builder.create_block();
        let source = builder
            .append_constant(block, u64_ty, constant, None)
            .unwrap();
        let pointer_value = builder
            .append_cast(block, pointer, source, CastKind::Pointer, None)
            .unwrap();
        let boolean = builder
            .append_cast(block, bool_ty, pointer_value, CastKind::Explicit, None)
            .unwrap();
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![boolean, source],
                },
                None,
            )
            .unwrap();
        let function = builder.finish().unwrap();
        let result = execute(&fixture, function).unwrap();
        assert_eq!(result[0], [u8::from(value != 0)], "pointer {value:#x}");
        assert_eq!(result[1], value.to_le_bytes(), "pointer source {value:#x}");
    }
}

#[test]
fn unsigned_maximum_to_s64_is_not_admitted_as_negative_one() {
    let source = BigInt::from(u128::MAX);
    let unchecked = integer_cast(
        PrimitiveType::U128,
        PrimitiveType::S64,
        source.clone(),
        CastKind::Unchecked,
    )
    .unwrap();
    assert_eq!(unchecked[0], (-1i64).to_le_bytes());
    assert_eq!(unchecked[1], u128::MAX.to_le_bytes());

    let result = integer_cast(
        PrimitiveType::U128,
        PrimitiveType::S64,
        source,
        CastKind::Explicit,
    );
    match result {
        Err(error) => assert_cast_bounds(
            error,
            "cast of 340282366920938463463374607431768211455 does not fit s64",
        ),
        Ok(values) => panic!(
            "U128::MAX became a signed negative value: source={:02x?}, result={:02x?}",
            values[1], values[0]
        ),
    }
}

#[test]
fn float_to_unsigned_128_accepts_finite_in_range_values() {
    let high_half = 2f64.powi(127);
    let result = float_cast(
        FloatBits::F64(high_half.to_bits()),
        PrimitiveType::U128,
        CastKind::Explicit,
    )
    .unwrap_or_else(|error| panic!("2^127 is inside u128: {error:?}"));
    assert_eq!(result.0[0], (1u128 << 127).to_le_bytes());
    assert_eq!(result.0[1], result.1);

    let unchecked = float_cast(
        FloatBits::F64(high_half.to_bits()),
        PrimitiveType::U128,
        CastKind::Unchecked,
    )
    .unwrap();
    assert_eq!(unchecked.0[0], (1u128 << 127).to_le_bytes());
    assert_eq!(unchecked.0[1], high_half.to_le_bytes());

    let below_limit = f64::from_bits(2f64.powi(128).to_bits() - 1);
    let result = float_cast(
        FloatBits::F64(below_limit.to_bits()),
        PrimitiveType::U128,
        CastKind::Explicit,
    )
    .unwrap_or_else(|error| panic!("largest f64 below 2^128 is in u128: {error:?}"));
    assert_eq!(result.0[0], (below_limit as u128).to_le_bytes());
    assert_eq!(result.0[1], result.1);

    let largest_f32 = f32::MAX;
    let result = float_cast(
        FloatBits::F32(largest_f32.to_bits()),
        PrimitiveType::U128,
        CastKind::Explicit,
    )
    .unwrap_or_else(|error| panic!("largest finite f32 is in u128: {error:?}"));
    assert_eq!(result.0[0], (largest_f32 as u128).to_le_bytes());
    assert_eq!(result.0[1], result.1);

    let one_past = float_cast(
        FloatBits::F64(2f64.powi(128).to_bits()),
        PrimitiveType::U128,
        CastKind::Explicit,
    )
    .unwrap_err();
    assert_eq!(
        one_past.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CastBounds)
    );

    let signed_min = -2f64.powi(127);
    let (returned, source_bytes) = float_cast(
        FloatBits::F64(signed_min.to_bits()),
        PrimitiveType::S128,
        CastKind::Explicit,
    )
    .unwrap_or_else(|error| panic!("S128 minimum is representable: {error:?}"));
    assert_eq!(source_bytes, signed_min.to_le_bytes());
    assert_eq!(returned[1], source_bytes);
    assert_eq!(returned[0], i128::MIN.to_le_bytes());

    let signed_one_past = float_cast(
        FloatBits::F64(2f64.powi(127).to_bits()),
        PrimitiveType::S128,
        CastKind::Explicit,
    )
    .unwrap_err();
    assert_eq!(
        signed_one_past.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CastBounds)
    );

    let negative_unsigned = float_cast(
        FloatBits::F64((-1f64).to_bits()),
        PrimitiveType::U128,
        CastKind::Explicit,
    )
    .unwrap_err();
    assert_eq!(
        negative_unsigned.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CastBounds)
    );
    let positive_fraction = 1.75f64;
    let (returned, source_bytes) = float_cast(
        FloatBits::F64(positive_fraction.to_bits()),
        PrimitiveType::U128,
        CastKind::Explicit,
    )
    .unwrap();
    assert_eq!(source_bytes, positive_fraction.to_le_bytes());
    assert_eq!(returned[0], 1u128.to_le_bytes());
    assert_eq!(returned[1], source_bytes);

    let negative_fraction = -1.75f64;
    let (returned, source_bytes) = float_cast(
        FloatBits::F64(negative_fraction.to_bits()),
        PrimitiveType::S128,
        CastKind::Explicit,
    )
    .unwrap();
    assert_eq!(source_bytes, negative_fraction.to_le_bytes());
    assert_eq!(returned[0], (-1i128).to_le_bytes());
    assert_eq!(returned[1], source_bytes);
}

#[test]
fn float_integer_residues_do_not_saturate_at_host_or_destination_limits() {
    for (source, target, expected) in [
        (
            FloatBits::F64(0x4070_1C00_0000_0000),
            PrimitiveType::U8,
            vec![1],
        ),
        (
            FloatBits::F64(0xBFFC_0000_0000_0000),
            PrimitiveType::U8,
            vec![255],
        ),
        (
            FloatBits::F64(0x43F0_0000_0000_0000),
            PrimitiveType::U64,
            0u64.to_le_bytes().to_vec(),
        ),
        (
            FloatBits::F64(0x47F0_0000_0000_0001),
            PrimitiveType::U128,
            (1u128 << 76).to_le_bytes().to_vec(),
        ),
        (
            FloatBits::F64(0xC7F0_0000_0000_0001),
            PrimitiveType::S128,
            (0u128.wrapping_sub(1u128 << 76)).to_le_bytes().to_vec(),
        ),
        (
            FloatBits::F64(0x7FEF_FFFF_FFFF_FFFF),
            PrimitiveType::U8,
            vec![0],
        ),
    ] {
        for kind in [CastKind::Unchecked, CastKind::Truncate] {
            let (returned, bytes) = float_cast(source, target, kind).unwrap();
            assert_eq!(returned[0], expected, "{source:?} -> {target:?} {kind:?}");
            assert_eq!(returned[1], bytes, "conversion modified its source");
        }
        assert_eq!(
            float_cast(source, target, CastKind::Explicit)
                .unwrap_err()
                .kind,
            super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CastBounds),
        );
    }
}

#[test]
fn checked_float_casts_fit_after_truncation_and_preserve_source_width() {
    for (source, target, expected) in [
        (
            FloatBits::F64(0xBFE0_0000_0000_0000),
            PrimitiveType::U8,
            vec![0],
        ),
        (
            FloatBits::F64(0xC060_1000_0000_0000),
            PrimitiveType::S8,
            vec![128],
        ),
        (
            FloatBits::F64(0x406F_F800_0000_0000),
            PrimitiveType::U8,
            vec![255],
        ),
        (
            FloatBits::F32(0x4B80_0000),
            PrimitiveType::U32,
            16_777_216u32.to_le_bytes().to_vec(),
        ),
        (
            FloatBits::F64(0x4170_0000_1000_0000),
            PrimitiveType::U32,
            16_777_217u32.to_le_bytes().to_vec(),
        ),
    ] {
        let (returned, bytes) = float_cast(source, target, CastKind::Explicit).unwrap();
        assert_eq!(returned[0], expected, "{source:?} -> {target:?}");
        assert_eq!(returned[1], bytes);
    }
}

#[test]
fn selected_float_reinterpret_preserves_nonfinite_payload_bits() {
    for (source, target, expected) in [
        (
            FloatBits::F32(0x7FC1_2345),
            PrimitiveType::U32,
            0x7FC1_2345u32.to_le_bytes().to_vec(),
        ),
        (
            FloatBits::F64(0xFFF8_0000_0000_0123),
            PrimitiveType::U64,
            0xFFF8_0000_0000_0123u64.to_le_bytes().to_vec(),
        ),
    ] {
        let (returned, bytes) = float_cast(source, target, CastKind::Reinterpret).unwrap();
        assert_eq!(returned[0], expected);
        assert_eq!(returned[1], bytes);
    }
}

#[test]
fn float_bool_truth_is_distinct_from_numeric_domain_and_residue() {
    for (source, expected) in [
        (FloatBits::F32(0x8000_0000), 0),
        (FloatBits::F64(0), 0),
        (FloatBits::F32(1), 1),
        (FloatBits::F64(0xBFE0_0000_0000_0000), 1),
        (FloatBits::F64(0x7FF0_0000_0000_0000), 1),
        (FloatBits::F64(0x7FF8_0000_0000_0123), 1),
    ] {
        let (returned, bytes) =
            float_cast(source, PrimitiveType::Bool, CastKind::Unchecked).unwrap();
        assert_eq!(returned[0], [expected]);
        assert_eq!(returned[1], bytes);
    }
    for source in [
        FloatBits::F32(0x7F80_0000),
        FloatBits::F64(0xFFF0_0000_0000_0000),
        FloatBits::F64(0x7FF8_0000_0000_0123),
    ] {
        for kind in [CastKind::Explicit, CastKind::Unchecked, CastKind::Truncate] {
            let error = float_cast(source, PrimitiveType::U128, kind).unwrap_err();
            assert_eq!(
                error.kind,
                super::super::FaultKind::ProgramBehavior(
                    super::super::ProgramBehaviorKind::CastBounds
                ),
            );
            assert!(error.message.contains("nonfinite"), "{error:?}");
        }
    }
}

#[test]
fn comparisons_all_widths_signs_and_relations() {
    let mut failures = Vec::new();
    for primitive in INTEGER_TYPES {
        let (bits, signed, minimum, maximum) = domain(primitive);
        let boundaries = if signed {
            [minimum, maximum]
        } else {
            [BigInt::from(0), maximum]
        };
        let pairs = boundaries
            .into_iter()
            .flat_map(|boundary| {
                [
                    (boundary.clone(), BigInt::from(0)),
                    (BigInt::from(0), boundary.clone()),
                    (boundary.clone(), boundary),
                ]
            })
            .collect::<Vec<_>>();
        for (left, right) in pairs {
            for op in [
                CompareOp::Equal,
                CompareOp::NotEqual,
                CompareOp::Less,
                CompareOp::LessEqual,
                CompareOp::Greater,
                CompareOp::GreaterEqual,
            ] {
                let expected = [u8::from(match op {
                    CompareOp::Equal => left == right,
                    CompareOp::NotEqual => left != right,
                    CompareOp::Less => left < right,
                    CompareOp::LessEqual => left <= right,
                    CompareOp::Greater => left > right,
                    CompareOp::GreaterEqual => left >= right,
                })];
                let mut fixture = Fixture::new();
                let input = fixture.primitive(primitive);
                let result = fixture.primitive(PrimitiveType::Bool);
                let operands = [left.clone(), right.clone()];
                let function = function(
                    &mut fixture,
                    input,
                    result,
                    &operands,
                    Operation::Compare(op),
                );
                check(
                    &format!("{primitive:?} {left} {op:?} {right}"),
                    bits,
                    &operands,
                    execute(&fixture, function),
                    &expected,
                    &mut failures,
                );
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn integer_to_float_all_widths_and_signedness() {
    let mut failures = Vec::new();
    for primitive in INTEGER_TYPES {
        let (bits, signed, minimum, maximum) = domain(primitive);
        let mut values = vec![BigInt::from(0), BigInt::from(1), maximum];
        if signed {
            values.push(minimum);
        }
        for value in values {
            for floating in [PrimitiveType::F32, PrimitiveType::F64] {
                let expected = match (signed, floating) {
                    (true, PrimitiveType::F32) => {
                        (value.to_i128().unwrap() as f32).to_le_bytes().to_vec()
                    },
                    (true, PrimitiveType::F64) => {
                        (value.to_i128().unwrap() as f64).to_le_bytes().to_vec()
                    },
                    (false, PrimitiveType::F32) => {
                        (value.to_u128().unwrap() as f32).to_le_bytes().to_vec()
                    },
                    (false, PrimitiveType::F64) => {
                        (value.to_u128().unwrap() as f64).to_le_bytes().to_vec()
                    },
                    _ => unreachable!(),
                };
                let mut fixture = Fixture::new();
                let input = fixture.primitive(primitive);
                let result = fixture.primitive(floating);
                let function = function(
                    &mut fixture,
                    input,
                    result,
                    std::slice::from_ref(&value),
                    Operation::Cast(result, CastKind::Explicit),
                );
                check(
                    &format!("{primitive:?} {value} -> {floating:?}"),
                    bits,
                    std::slice::from_ref(&value),
                    execute(&fixture, function),
                    &expected,
                    &mut failures,
                );
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn right_shift_all_widths_and_last_valid_count() {
    let mut failures = Vec::new();
    for primitive in INTEGER_TYPES {
        let (bits, signed, minimum, maximum) = domain(primitive);
        let mut values = vec![maximum];
        if signed {
            values.push(minimum);
        }
        for left in values {
            for shift in [0u16, 1, bits - 1, bits, bits + 1] {
                let expected = if shift >= bits {
                    if signed && left < BigInt::from(0) {
                        integer_bytes(&BigInt::from(-1), bits)
                    } else {
                        vec![0; usize::from(bits / 8)]
                    }
                } else if signed {
                    integer_bytes(&BigInt::from(left.to_i128().unwrap() >> shift), bits)
                } else {
                    integer_bytes(&BigInt::from(left.to_u128().unwrap() >> shift), bits)
                };
                let mut fixture = Fixture::new();
                let input = fixture.primitive(primitive);
                let operands = [left.clone(), BigInt::from(shift)];
                let function = function(
                    &mut fixture,
                    input,
                    input,
                    &operands,
                    Operation::Binary(BinaryOp::Shr, OverflowMode::Wrapping),
                );
                check(
                    &format!("{primitive:?} {left} >> {shift}"),
                    bits,
                    &operands,
                    execute(&fixture, function),
                    &expected,
                    &mut failures,
                );
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn left_shift_checked_last_valid_unsigned_and_signed_minimum() {
    let mut failures = Vec::new();
    for primitive in INTEGER_TYPES {
        let (bits, signed, ..) = domain(primitive);
        let lhs = BigInt::from(if signed { -1 } else { 1 });
        let shift = bits - 1;
        let expected_value = &lhs << usize::from(shift);
        let expected = integer_bytes(&expected_value, bits);
        let mut fixture = Fixture::new();
        let input = fixture.primitive(primitive);
        let operands = [lhs, BigInt::from(shift)];
        let function = function(
            &mut fixture,
            input,
            input,
            &operands,
            Operation::Binary(BinaryOp::Shl, OverflowMode::Checked),
        );
        check(
            &format!("{primitive:?} checked << {shift}"),
            bits,
            &operands,
            execute(&fixture, function),
            &expected,
            &mut failures,
        );
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn checked_left_shift_discards_value_bits_at_its_declared_width() {
    let cases = [
        (PrimitiveType::S8, BigInt::from(64), 1),
        (PrimitiveType::U8, BigInt::from(128), 1),
        (PrimitiveType::S128, BigInt::from(1), 127),
        (PrimitiveType::S128, BigInt::from(-2), 127),
        (PrimitiveType::U128, BigInt::from(2), 127),
    ];
    for (primitive, lhs, count) in cases {
        let (bits, ..) = domain(primitive);
        let mathematical = &lhs << count;
        let expected = integer_bytes(&mathematical, bits);
        for overflow in [
            OverflowMode::Checked,
            OverflowMode::Wrapping,
            OverflowMode::Undefined,
        ] {
            for mode in [
                jai_engine::RuntimeCheckMode::OFF,
                jai_engine::RuntimeCheckMode::FATAL,
            ] {
                let mut fixture = Fixture::new();
                let ty = fixture.primitive(primitive);
                let operands = [lhs.clone(), BigInt::from(count)];
                let function = function(
                    &mut fixture,
                    ty,
                    ty,
                    &operands,
                    Operation::Binary(BinaryOp::Shl, overflow),
                );
                let values = execute_with_mode(&fixture, function, mode)
                    .expect("primitive shift is a fixed-width bitvector operation");
                assert_eq!(
                    values[0], expected,
                    "{primitive:?} {lhs} << {count}, {overflow:?}, {mode:?}"
                );
            }
        }
    }
}

#[test]
fn negative_signed_shift_counts_fault_for_their_exact_reason() {
    for primitive in [
        PrimitiveType::S8,
        PrimitiveType::S16,
        PrimitiveType::S32,
        PrimitiveType::S64,
        PrimitiveType::S128,
    ] {
        for op in [BinaryOp::Shl, BinaryOp::Shr] {
            for overflow in [
                OverflowMode::Checked,
                OverflowMode::Wrapping,
                OverflowMode::Undefined,
            ] {
                for mode in [
                    jai_engine::RuntimeCheckMode::OFF,
                    jai_engine::RuntimeCheckMode::NONFATAL,
                    jai_engine::RuntimeCheckMode::FATAL,
                ] {
                    let mut fixture = Fixture::new();
                    let input = fixture.primitive(primitive);
                    let operands = [BigInt::from(1), BigInt::from(-1)];
                    let function = function(
                        &mut fixture,
                        input,
                        input,
                        &operands,
                        Operation::Binary(op, overflow),
                    );
                    let error = execute_with_mode(&fixture, function, mode).unwrap_err();
                    assert_eq!(
                        error.message, "negative shift amount",
                        "{primitive:?} {op:?} {overflow:?} {mode:?}"
                    );
                }
            }
        }
    }
}

fn execute_binary(
    primitive: PrimitiveType,
    lhs: BigInt,
    rhs: BigInt,
    op: BinaryOp,
    mode: jai_engine::RuntimeCheckMode,
    warning: Option<&str>,
) -> Vec<u8> {
    let mut fixture = Fixture::new();
    let ty = fixture.primitive(primitive);
    let function = function(
        &mut fixture,
        ty,
        ty,
        &[lhs, rhs],
        Operation::Binary(op, OverflowMode::Checked),
    );
    let mut machine = Machine::new().unwrap();
    let values = execute_on(&mut machine, &fixture, function, mode).unwrap();
    let warnings: Vec<_> = machine
        .drain_warnings()
        .map(|(_, message)| message)
        .collect();
    assert_eq!(warnings, warning.as_slice(), "{primitive:?} {op:?}");
    values[0].clone()
}

fn execute_binary_fault(
    primitive: PrimitiveType,
    lhs: BigInt,
    rhs: BigInt,
    op: BinaryOp,
    mode: jai_engine::RuntimeCheckMode,
) -> super::super::Fault {
    let mut fixture = Fixture::new();
    let ty = fixture.primitive(primitive);
    let function = function(
        &mut fixture,
        ty,
        ty,
        &[lhs, rhs],
        Operation::Binary(op, OverflowMode::Checked),
    );
    execute_with_mode(&fixture, function, mode).unwrap_err()
}

fn assert_overflow_fault(error: super::super::Fault, expected_message: &str) {
    assert_eq!(
        error.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::Overflow),
        "{error:?}"
    );
    assert_eq!(error.message, expected_message);
}

#[test]
fn fatal_signed_integer_overflow_names_operands_and_width() {
    assert_overflow_fault(
        execute_binary_fault(
            PrimitiveType::S8,
            BigInt::from(127),
            BigInt::from(1),
            BinaryOp::Add,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        "arithmetic overflow: 127 + 1 does not fit in `s8`",
    );
    assert_overflow_fault(
        execute_binary_fault(
            PrimitiveType::S8,
            BigInt::from(64),
            BigInt::from(2),
            BinaryOp::Mul,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        "arithmetic overflow: 64 * 2 does not fit in `s8`",
    );
    assert_overflow_fault(
        execute_binary_fault(
            PrimitiveType::S8,
            BigInt::from(-128),
            BigInt::from(1),
            BinaryOp::Sub,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        "arithmetic overflow: -128 - 1 does not fit in `s8`",
    );
}

#[test]
fn fatal_unsigned_integer_overflow_names_operands_and_width() {
    assert_overflow_fault(
        execute_binary_fault(
            PrimitiveType::U8,
            BigInt::from(255),
            BigInt::from(1),
            BinaryOp::Add,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        "arithmetic overflow: 255 + 1 does not fit in `u8`",
    );
    assert_overflow_fault(
        execute_binary_fault(
            PrimitiveType::U8,
            BigInt::from(16),
            BigInt::from(16),
            BinaryOp::Mul,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        "arithmetic overflow: 16 * 16 does not fit in `u8`",
    );
    assert_overflow_fault(
        execute_binary_fault(
            PrimitiveType::U8,
            BigInt::from(0),
            BigInt::from(1),
            BinaryOp::Sub,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        "arithmetic overflow: 0 - 1 does not fit in `u8`",
    );
}

#[test]
fn signed_minimum_division_faults_but_its_exact_remainder_is_zero() {
    for (ty, min, bytes, message) in [
        (
            PrimitiveType::S8,
            i128::from(i8::MIN),
            1,
            "arithmetic overflow: -128 / -1 does not fit in `s8`",
        ),
        (
            PrimitiveType::S128,
            i128::MIN,
            16,
            "arithmetic overflow: -170141183460469231731687303715884105728 / -1 does not fit in `s128`",
        ),
    ] {
        assert_overflow_fault(
            execute_binary_fault(
                ty,
                min.into(),
                (-1).into(),
                BinaryOp::Div,
                jai_engine::RuntimeCheckMode::FATAL,
            ),
            message,
        );
        assert_eq!(
            execute_binary(
                ty,
                min.into(),
                (-1).into(),
                BinaryOp::Rem,
                jai_engine::RuntimeCheckMode::FATAL,
                None,
            ),
            vec![0; bytes]
        );
    }
}

#[test]
fn nonfatal_shift_does_not_report_and_arithmetic_overflow_still_does() {
    use PrimitiveType::{S8, S128, U128};
    use jai_engine::RuntimeCheckMode::NONFATAL;

    let high_bit = (1_u128 << 127).to_le_bytes();
    let zero = [0; 16];
    for (ty, lhs, count, expected) in [
        (S128, -1, 127_u128, high_bit),
        (U128, 1, 127, high_bit),
        (S128, 1, 127, high_bit),
        (U128, 2, 127, zero),
        (U128, 1, 128, zero),
        (U128, 1, u128::MAX, zero),
        (U128, 0, u128::MAX, zero),
    ] {
        assert_eq!(
            execute_binary(ty, lhs.into(), count.into(), BinaryOp::Shl, NONFATAL, None),
            expected,
            "{ty:?}: {lhs} << {count}"
        );
    }
    assert_eq!(
        execute_binary(
            S8,
            127.into(),
            1.into(),
            BinaryOp::Add,
            NONFATAL,
            Some("arithmetic overflow: 127 + 1 wraps to -128 (`s8`)")
        ),
        [0x80]
    );
    assert_eq!(
        execute_binary(
            S128,
            i128::MIN.into(),
            (-1).into(),
            BinaryOp::Div,
            NONFATAL,
            Some(&format!(
                "arithmetic overflow: {} / -1 wraps to {} (`s128`)",
                i128::MIN,
                i128::MIN
            ))
        ),
        high_bit
    );
    assert_eq!(
        execute_binary(
            S128,
            i128::MIN.into(),
            (-1).into(),
            BinaryOp::Rem,
            NONFATAL,
            None
        ),
        zero
    );
}

#[test]
fn verifier_rejects_unsigned_overflow_and_mismatched_compare_operands() {
    let mut fixture = Fixture::new();
    let u128 = fixture.primitive(PrimitiveType::U128);
    let bool_ty = fixture.primitive(PrimitiveType::Bool);
    let oversized = BigInt::from(1u8) << 128usize;
    let function = function(
        &mut fixture,
        u128,
        bool_ty,
        std::slice::from_ref(&oversized),
        Operation::Cast(bool_ty, CastKind::Explicit),
    );
    let errors = TypedConstantEnvironment::new(
        &fixture.constants,
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        None,
    )
    .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
    .unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::Constant {reason: VerifyConstantReason::IntegerOutOfRange { value, minimum, maximum }, ..}
        if value == "340282366920938463463374607431768211456"
        && minimum == "0"
        && maximum == "340282366920938463463374607431768211455")), "{errors:#?}");

    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder =
        FunctionBuilder::new(SignatureId(583), signature(vec![u128, s64], vec![bool_ty]));
    let block = builder.create_block();
    let left = builder
        .add_block_parameter(block, u128, jai_jir::ValueClass::Runtime)
        .unwrap();
    let right = builder
        .add_block_parameter(block, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let answer = builder
        .append_compare(block, bool_ty, left, right, CompareOp::Less, None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![answer],
            },
            None,
        )
        .unwrap();
    let errors = builder.finish().unwrap_err();
    assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::TypeMismatch {label: "compare operand", expected: Some(expected), actual: Some(actual), ..}
        if *expected == u128 && *actual == s64)), "{errors:#?}");
}

#[test]
fn checked_integer_casts_use_source_signedness_and_keep_unchecked_wrapping() {
    let identities = [
        (
            PrimitiveType::U128,
            BigInt::from(0u8),
            0u128.to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U128,
            BigInt::from(1u8) << 127usize,
            (1u128 << 127).to_le_bytes().to_vec(),
        ),
        (
            PrimitiveType::U128,
            BigInt::from(u128::MAX),
            u128::MAX.to_le_bytes().to_vec(),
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
    ];
    for (primitive, source, expected) in identities {
        let result = integer_cast(primitive, primitive, source, CastKind::Explicit)
            .unwrap_or_else(|error| panic!("{primitive:?} identity must fit: {error:?}"));
        assert_eq!(result[0], expected, "{primitive:?} identity result bytes");
        assert_eq!(result[1], expected, "{primitive:?} identity source bytes");
    }

    let widened = integer_cast(
        PrimitiveType::U64,
        PrimitiveType::U128,
        BigInt::from(u64::MAX),
        CastKind::Explicit,
    )
    .unwrap();
    assert_eq!(widened[0], (u64::MAX as u128).to_le_bytes());
    assert_eq!(widened[1], u64::MAX.to_le_bytes());

    let maximum = BigInt::from(u128::MAX);
    let valid = integer_cast(
        PrimitiveType::U128,
        PrimitiveType::U128,
        maximum.clone(),
        CastKind::Explicit,
    );
    match valid {
        Ok(values) => {
            assert_eq!(values[0], u128::MAX.to_le_bytes());
            assert_eq!(values[1], u128::MAX.to_le_bytes());
        },
        Err(error) => panic!("U128 identity must fit its own source domain: {error:?}"),
    }

    for (target, name) in [
        (PrimitiveType::S64, "s64"),
        (PrimitiveType::S128, "s128"),
        (PrimitiveType::U64, "u64"),
    ] {
        let error = integer_cast(
            PrimitiveType::U128,
            target,
            maximum.clone(),
            CastKind::Explicit,
        )
        .unwrap_err();
        assert_cast_bounds(
            error,
            &format!("cast of 340282366920938463463374607431768211455 does not fit {name}"),
        );
    }

    let signed_negative = integer_cast(
        PrimitiveType::S128,
        PrimitiveType::U128,
        BigInt::from(-1),
        CastKind::Explicit,
    )
    .unwrap_err();
    assert_cast_bounds(signed_negative, "cast of -1 does not fit u128");
    let signed_narrowing = integer_cast(
        PrimitiveType::S128,
        PrimitiveType::U8,
        BigInt::from(-300),
        CastKind::Explicit,
    )
    .unwrap_err();
    assert_cast_bounds(signed_narrowing, "cast of -300 does not fit u8");
    let unsigned_narrowing = integer_cast(
        PrimitiveType::U16,
        PrimitiveType::U8,
        BigInt::from(300),
        CastKind::Explicit,
    )
    .unwrap_err();
    assert_cast_bounds(unsigned_narrowing, "cast of 300 does not fit u8");

    let unchecked_unsigned_identity = integer_cast(
        PrimitiveType::U128,
        PrimitiveType::U128,
        maximum.clone(),
        CastKind::Unchecked,
    )
    .unwrap();
    assert_eq!(unchecked_unsigned_identity[0], u128::MAX.to_le_bytes());
    let unchecked_unsigned_to_signed = integer_cast(
        PrimitiveType::U128,
        PrimitiveType::S64,
        maximum,
        CastKind::Unchecked,
    )
    .unwrap();
    assert_eq!(unchecked_unsigned_to_signed[0], (-1i64).to_le_bytes());
    let unchecked_negative_to_unsigned = integer_cast(
        PrimitiveType::S128,
        PrimitiveType::U8,
        BigInt::from(-300),
        CastKind::Unchecked,
    )
    .unwrap();
    assert_eq!(unchecked_negative_to_unsigned[0], [212]);
    let unchecked_narrowing = integer_cast(
        PrimitiveType::U16,
        PrimitiveType::U8,
        BigInt::from(300),
        CastKind::Unchecked,
    )
    .unwrap();
    assert_eq!(unchecked_narrowing[0], [44]);
}

#[test]
fn shift_count_boundary_sisters_keep_unsigned_counts_and_overshift_policy() {
    let mut failures = Vec::new();
    for primitive in INTEGER_TYPES {
        let (bits, _, _, maximum) = domain(primitive);
        let mut counts = vec![BigInt::from(bits), BigInt::from(bits + 1), maximum.clone()];
        if BigInt::from(128u16) <= maximum {
            counts.push(BigInt::from(128u16));
        }
        for count in counts {
            for op in [BinaryOp::Shl, BinaryOp::Shr] {
                let mut fixture = Fixture::new();
                let input = fixture.primitive(primitive);
                let operands = [BigInt::from(1), count.clone()];
                let function = function(
                    &mut fixture,
                    input,
                    input,
                    &operands,
                    Operation::Binary(op, OverflowMode::Wrapping),
                );
                check(
                    &format!("{primitive:?} {op:?} wrapping oversized {count}"),
                    bits,
                    &operands,
                    execute(&fixture, function),
                    &vec![0; usize::from(bits / 8)],
                    &mut failures,
                );
            }
        }
        let count = BigInt::from(bits);
        for mode in [
            jai_engine::RuntimeCheckMode::OFF,
            jai_engine::RuntimeCheckMode::FATAL,
        ] {
            let mut fixture = Fixture::new();
            let input = fixture.primitive(primitive);
            let operands = [BigInt::from(1), count.clone()];
            let function = function(
                &mut fixture,
                input,
                input,
                &operands,
                Operation::Binary(BinaryOp::Shl, OverflowMode::Checked),
            );
            let expected = vec![0; usize::from(bits / 8)];
            check(
                &format!("{primitive:?} checked oversized << with {mode:?}"),
                bits,
                &operands,
                execute_with_mode(&fixture, function, mode),
                &expected,
                &mut failures,
            );
        }
        for mode in [
            jai_engine::RuntimeCheckMode::OFF,
            jai_engine::RuntimeCheckMode::NONFATAL,
            jai_engine::RuntimeCheckMode::FATAL,
        ] {
            let mut fixture = Fixture::new();
            let input = fixture.primitive(primitive);
            let operands = [BigInt::from(0), maximum.clone()];
            let function = function(
                &mut fixture,
                input,
                input,
                &operands,
                Operation::Binary(BinaryOp::Shl, OverflowMode::Checked),
            );
            check(
                &format!("{primitive:?} zero checked shl by maximum with mode {mode:?}"),
                bits,
                &operands,
                execute_with_mode(&fixture, function, mode),
                &vec![0; usize::from(bits / 8)],
                &mut failures,
            );
        }
        if primitive == PrimitiveType::U128 {
            let count = BigInt::from(u128::MAX);
            for mode in [
                jai_engine::RuntimeCheckMode::OFF,
                jai_engine::RuntimeCheckMode::FATAL,
            ] {
                let mut fixture = Fixture::new();
                let input = fixture.primitive(primitive);
                let operands = [BigInt::from(1), count.clone()];
                let function = function(
                    &mut fixture,
                    input,
                    input,
                    &operands,
                    Operation::Binary(BinaryOp::Shl, OverflowMode::Checked),
                );
                check(
                    &format!("U128 checked shift by U128::MAX with {mode:?}"),
                    bits,
                    &operands,
                    execute_with_mode(&fixture, function, mode),
                    &[0; 16],
                    &mut failures,
                );
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn mixed_width_shift_counts_keep_their_original_sign_and_magnitude() {
    let cases = [
        (
            PrimitiveType::U8,
            PrimitiveType::U64,
            BigInt::from(1),
            BigInt::from(256u16),
            BinaryOp::Shl,
            BigInt::from(0),
        ),
        (
            PrimitiveType::S8,
            PrimitiveType::S64,
            BigInt::from(1),
            BigInt::from(256u16),
            BinaryOp::Shl,
            BigInt::from(0),
        ),
        (
            PrimitiveType::S8,
            PrimitiveType::U64,
            BigInt::from(-2),
            BigInt::from(256u16),
            BinaryOp::Shr,
            BigInt::from(-1),
        ),
        (
            PrimitiveType::S8,
            PrimitiveType::U64,
            BigInt::from(-2),
            BigInt::from(1u8) << 63usize,
            BinaryOp::Shr,
            BigInt::from(-1),
        ),
        (
            PrimitiveType::U8,
            PrimitiveType::U128,
            BigInt::from(1),
            BigInt::from(1u8) << 127usize,
            BinaryOp::Shl,
            BigInt::from(0),
        ),
        (
            PrimitiveType::U128,
            PrimitiveType::U8,
            BigInt::from(1),
            BigInt::from(127u8),
            BinaryOp::Shl,
            BigInt::from(1u8) << 127usize,
        ),
    ];
    for (left_type, count_type, left, count, op, expected) in cases {
        let mut fixture = Fixture::new();
        let function = mixed_shift_function(&mut fixture, left_type, count_type, left, count, op);
        let output = execute(&fixture, function).expect("valid mixed-width shift");
        assert_eq!(
            output[0],
            integer_bytes(&expected, domain(left_type).0),
            "{left_type:?} {op:?} {count_type:?} count"
        );
    }

    let mut fixture = Fixture::new();
    let function = mixed_shift_function(
        &mut fixture,
        PrimitiveType::U8,
        PrimitiveType::S64,
        BigInt::from(1),
        BigInt::from(-1),
        BinaryOp::Shl,
    );
    let fault = execute(&fixture, function).expect_err("negative signed count must fail");
    assert!(
        fault.message.contains("negative shift amount"),
        "wrong fault for negative mixed-width count: {fault}"
    );
}

#[test]
fn trace_restore_and_checked_descriptor_load_keep_each_budget_pc() {
    use crate::VmExecutionBudget;
    use crate::machine::{Outcome, Registers};
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let string = fixture.primitive(PrimitiveType::String);
    let int = fixture.primitive(PrimitiveType::S64);
    let ptr = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![byte, byte, byte]));
    let block = b.create_block();
    let node = b.add_stack_place(byte, 1);
    b.append_alloc_stack(block, node, None).unwrap();
    let previous = b.last_instruction();
    let seed = b
        .append_constant(block, byte, fixture.integer(1), None)
        .unwrap();
    b.append_store(block, node, seed, None).unwrap();
    let before = b
        .append_constant(block, byte, fixture.integer(42), None)
        .unwrap();
    b.append_store(block, node, before, None).unwrap();
    let address = b.append_address_of(block, ptr, node, None).unwrap();
    b.mark_stack_trace_since(previous);
    let through = b
        .append_project_dereference(block, address, byte, 1, None)
        .unwrap();
    let descriptor = b.add_stack_place(string, 8);
    b.append_alloc_stack(block, descriptor, None).unwrap();
    let text = fixture
        .constants
        .intern(ConstantValue::String(b"abc".to_vec()));
    let value = b.append_constant(block, string, text, None).unwrap();
    b.append_store(block, descriptor, value, None).unwrap();
    let index = b
        .append_constant(block, int, fixture.integer(1), None)
        .unwrap();
    let destination = b
        .append_project_index_at(block, descriptor, index, byte, 1, true, None)
        .unwrap();
    b.append_store(block, destination, seed, None).unwrap();
    let element = b
        .append_project_index_at(block, descriptor, index, byte, 1, true, None)
        .unwrap();
    let loaded = b.append_load(block, element, None).unwrap();
    b.append_store(block, through, loaded, None).unwrap();
    let previous = b.last_instruction();
    b.append_store(block, through, before, None).unwrap();
    let first = b.append_load(block, through, None).unwrap();
    let observed = b.append_load(block, through, None).unwrap();
    b.mark_stack_trace_since(previous);
    b.set_terminator(
        block,
        Terminator::Return {
            values: vec![first, observed, loaded],
        },
        None,
    )
    .unwrap();
    let mut bodies = Bodies::default();
    let entry = key(1);
    bodies.functions.insert(entry.clone(), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let run = |fast, limit: Option<u64>| {
        let mut machine = Machine::new().unwrap();
        let id = machine.function_id(&inputs, &entry).unwrap();
        let code = machine.load(&mut Registers::default(), id).unwrap();
        if fast {
            let compiled = code.compiled_bytecode().unwrap();
            assert_eq!(compiled.fused_sites(), (2, 2));
        } else {
            assert!(code.bytecode.set(None).is_ok());
        }
        let budget = limit.map_or_else(
            VmExecutionBudget::unlimited,
            VmExecutionBudget::with_instruction_limit,
        );
        let result = match machine.run(
            Rc::clone(&inputs),
            &entry,
            &[],
            Some(&budget),
            jai_engine::RuntimeCheckMode::FATAL,
        ) {
            Ok(Outcome::Returned(values)) => Ok((
                values.bytes(0).unwrap().to_vec(),
                values.bytes(1).unwrap().to_vec(),
                values.bytes(2).unwrap().to_vec(),
            )),
            Ok(_) => panic!("unexpected stop"),
            Err(fault) => {
                let f = fault.into_detail();
                Err((
                    f.message,
                    f.trace.iter().map(|frame| frame.site()).collect::<Vec<_>>(),
                ))
            },
        };
        (result, budget.metrics())
    };
    let expected = run(false, None);
    assert_eq!(expected.0, Ok((vec![42], vec![42], vec![1])));
    assert_eq!(run(true, None), expected);
    for limit in 1..expected.1.instructions {
        assert_eq!(
            run(true, Some(limit)),
            run(false, Some(limit)),
            "limit {limit}"
        );
    }
}
