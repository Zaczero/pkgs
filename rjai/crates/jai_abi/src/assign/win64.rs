use jai_semantic_model::TypeId;

use super::AbiSignature;
use crate::classify::{AbiClassifier, EightbyteClass};
use crate::plan::canonical::{TypedParameter, TypedValue, ValueKind};
use crate::plan::{
    AbiPhysicalRegister, AbiPiece, AbiScalar, AbiSourceFragment, Alignment, CResultTransport,
    CoercionPart, CoercionPath, CoercionShape, DirectTransport, Extension, IndirectPurpose,
    IndirectTransport, IntegerWidth, NativeVariadicTail, ParameterCount, ParameterIndex,
    ParameterTransport, ReturnPointerEcho, ReturnTransport, SysVXmmCount, TypedAbiLocation,
    TypedStackSlot, ValueLayout, VariadicTransport, WIN64_ARGUMENT_POSITIONS, WIN64_SHADOW_BYTES,
    WIN64_SLOT_BYTES, Win64Gpr, Win64Xmm,
};
use crate::{AbiError, CDefaultPromotion};

fn invalid(message: &str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Win64ParameterAssignment {
    pub parameter: TypedParameter,
    pub float_mirror: Option<ParameterIndex>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Win64ReturnAssignment {
    pub values: Vec<TypedValue>,
    pub transport: ReturnTransport,
    pub next_argument_slot: u32,
}

pub(super) fn assign_parameter(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    argument_slot: &mut u32,
    stack: &mut u32,
    variadic_call: bool,
) -> Result<Win64ParameterAssignment, AbiError> {
    let (value, class) = classifier.classify_win64_type(ty)?;
    let TypedValue { layout, kind, .. } = value;
    let position = *argument_slot;
    let float_mirror = (variadic_call
        && position < u32::from(WIN64_ARGUMENT_POSITIONS)
        && matches!(
            kind,
            ValueKind::Scalar(AbiScalar::Float32 | AbiScalar::Float64)
        ))
    .then(|| ParameterIndex::new(position));
    let location = win64_argument_location(position, class, stack)?;
    let transport = if class == EightbyteClass::Memory {
        let copy_alignment = Alignment::new(layout.alignment().get().max(16))?;
        ParameterTransport::Indirect(IndirectTransport::new(
            ty,
            layout,
            location,
            IndirectPurpose::CCallerCopy,
            Some(copy_alignment),
        )?)
    } else {
        ParameterTransport::Direct(direct_transport(classifier, value, class, location)?)
    };
    *argument_slot = argument_slot
        .checked_add(1)
        .ok_or_else(|| invalid("Win64 argument position overflows"))?;
    Ok(Win64ParameterAssignment {
        parameter: TypedParameter { value, transport },
        float_mirror,
    })
}

pub(super) fn assign_return(
    classifier: &mut AbiClassifier<'_>,
    result: Option<TypeId>,
    forced_sret: bool,
) -> Result<Win64ReturnAssignment, AbiError> {
    let Some(ty) = result else {
        return Ok(Win64ReturnAssignment {
            values: Vec::new(),
            transport: ReturnTransport::Void,
            next_argument_slot: 0,
        });
    };
    let (value, class) = classifier.classify_win64_type(ty)?;
    let layout = value.layout;
    // Arguments use caller copies, but scalar __int128 results do not use
    // sret. A record of the same size still follows the memory class.
    if !forced_sret && value.kind == ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W128)) {
        let piece = AbiPiece::win64_i128_result(layout)?;
        let direct = DirectTransport::new(CoercionShape::Scalar(piece.carrier()), vec![piece])?;
        return Ok(Win64ReturnAssignment {
            values: vec![value],
            transport: ReturnTransport::Direct(direct),
            next_argument_slot: 0,
        });
    }
    if forced_sret || class == EightbyteClass::Memory {
        let result = CResultTransport::new(
            ty,
            layout,
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(0)?)),
            layout.alignment(),
            ReturnPointerEcho::EchoPointer,
        )?;
        return Ok(Win64ReturnAssignment {
            values: vec![value],
            transport: ReturnTransport::Indirect(result),
            next_argument_slot: 1,
        });
    }
    let location = match class {
        EightbyteClass::Integer => {
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(0)?))
        },
        EightbyteClass::Sse => {
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Xmm(Win64Xmm::new(0)?))
        },
        EightbyteClass::NoClass | EightbyteClass::Memory => {
            return Err(invalid("non-direct Win64 class reached return assignment"));
        },
    };
    Ok(Win64ReturnAssignment {
        values: vec![value],
        transport: ReturnTransport::Direct(direct_transport(classifier, value, class, location)?),
        next_argument_slot: 0,
    })
}

pub(super) fn variadic_transport(
    variadic: bool,
    fixed_parameter_count: usize,
    float_mirrors: Vec<ParameterIndex>,
    promotions: Vec<CDefaultPromotion>,
) -> Result<VariadicTransport, AbiError> {
    if !variadic {
        if !promotions.is_empty() {
            return Err(invalid(
                "nonvariadic Win64 signature has C default-promotion records",
            ));
        }
        return Ok(VariadicTransport::None);
    }
    let fixed_parameter_count = u32::try_from(fixed_parameter_count)
        .map_err(|_| invalid("fixed Win64 parameter count exceeds the plan range"))?;
    Ok(VariadicTransport::NativeTail(NativeVariadicTail::new(
        ParameterCount::new(fixed_parameter_count),
        SysVXmmCount::new(0)?,
        float_mirrors,
        promotions,
    )?))
}

pub(super) fn plan(
    classifier: &mut AbiClassifier<'_>,
    signature: &AbiSignature<'_>,
) -> Result<crate::plan::AbiPlan, AbiError> {
    let fixed_parameter_count = signature.fixed_parameters().len();
    let promotions = signature
        .variadic_actuals()
        .iter()
        .map(|&ty| classifier.c_default_promotion(ty))
        .collect::<Result<Vec<_>, _>>()?;
    let promoted_tail = promotions
        .iter()
        .map(|promotion| promotion.promoted_type())
        .collect::<Vec<_>>();
    let return_assignment = assign_return(
        classifier,
        signature.returns().first().copied(),
        signature.forces_sret(),
    )?;
    let mut argument_slot = return_assignment.next_argument_slot;
    let mut stack = WIN64_SHADOW_BYTES;
    let mut typed_parameters = Vec::with_capacity(fixed_parameter_count + promoted_tail.len());
    let mut float_mirrors = Vec::new();
    for &ty in signature.fixed_parameters().iter().chain(&promoted_tail) {
        let assignment = assign_parameter(
            classifier,
            ty,
            &mut argument_slot,
            &mut stack,
            signature.is_variadic(),
        )?;
        if let Some(mirror) = assignment.float_mirror {
            float_mirrors.push(mirror);
        }
        typed_parameters.push(assignment.parameter);
    }
    let variadic = variadic_transport(
        signature.is_variadic(),
        fixed_parameter_count,
        float_mirrors,
        promotions,
    )?;
    let typed = crate::plan::canonical::CanonicalAbiPlan::new_c(
        classifier.target,
        None,
        ParameterCount::new(
            u32::try_from(fixed_parameter_count)
                .map_err(|_| invalid("fixed Win64 parameter count exceeds the plan range"))?,
        ),
        typed_parameters,
        return_assignment.values,
        return_assignment.transport,
        variadic,
        stack
            .checked_next_multiple_of(16)
            .ok_or_else(|| invalid("Win64 outgoing stack area overflows"))?,
    )?;
    Ok(crate::plan::AbiPlan::new_typed(typed))
}

fn win64_argument_location(
    position: u32,
    class: EightbyteClass,
    stack: &mut u32,
) -> Result<TypedAbiLocation, AbiError> {
    if position < u32::from(WIN64_ARGUMENT_POSITIONS) {
        let index =
            u8::try_from(position).map_err(|_| invalid("Win64 register index overflows"))?;
        return match class {
            EightbyteClass::Sse => Ok(TypedAbiLocation::Register(AbiPhysicalRegister::Win64Xmm(
                Win64Xmm::new(index)?,
            ))),
            EightbyteClass::Integer | EightbyteClass::Memory => Ok(TypedAbiLocation::Register(
                AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(index)?),
            )),
            EightbyteClass::NoClass => {
                Err(invalid("Win64 argument has no physical register class"))
            },
        };
    }
    let offset = *stack;
    *stack = stack
        .checked_add(WIN64_SLOT_BYTES)
        .ok_or_else(|| invalid("Win64 outgoing stack area overflows"))?;
    Ok(TypedAbiLocation::Stack(TypedStackSlot::new(
        u64::from(offset),
        u64::from(WIN64_SLOT_BYTES),
        u64::from(WIN64_SLOT_BYTES),
    )?))
}

fn win64_carrier(
    ty: TypeId,
    layout: ValueLayout,
    kind: ValueKind,
    class: EightbyteClass,
) -> Result<AbiScalar, AbiError> {
    let carrier = match kind {
        ValueKind::Marker => return Err(invalid("Win64 C carrier cannot be a Jai marker")),
        ValueKind::Scalar(scalar) => scalar,
        ValueKind::Aggregate if class == EightbyteClass::Integer => {
            let bits = layout
                .size()
                .checked_mul(8)
                .and_then(|bits| u16::try_from(bits).ok())
                .and_then(IntegerWidth::from_bits)
                .ok_or_else(|| AbiError::UnsupportedType {
                    ty,
                    message: format!(
                        "Win64 direct aggregate width {} bytes is unsupported",
                        layout.size()
                    ),
                })?;
            AbiScalar::Integer(bits)
        },
        ValueKind::Aggregate => {
            return Err(invalid(
                "Win64 floating-point carrier is not a scalar source value",
            ));
        },
    };
    let expected = match class {
        EightbyteClass::Integer => super::super::plan::RegisterClass::GeneralPurpose,
        EightbyteClass::Sse => super::super::plan::RegisterClass::FloatingPoint,
        EightbyteClass::Memory | EightbyteClass::NoClass => {
            return Err(invalid("non-direct Win64 class has no carrier"));
        },
    };
    if carrier.register_class() != expected {
        return Err(invalid(
            "Win64 carrier disagrees with its positional register class",
        ));
    }
    Ok(carrier)
}

fn direct_transport(
    classifier: &mut AbiClassifier<'_>,
    value: TypedValue,
    class: EightbyteClass,
    location: TypedAbiLocation,
) -> Result<DirectTransport, AbiError> {
    let carrier = win64_carrier(value.ty, value.layout, value.kind, class)?;
    let fragments = classifier
        .payload_ranges(value.ty)?
        .into_iter()
        .map(|range| AbiSourceFragment::new(range, range.offset()))
        .collect();
    let piece = AbiPiece::new(
        fragments,
        carrier,
        if carrier == AbiScalar::Integer(IntegerWidth::W1) {
            Extension::Zero
        } else {
            Extension::None
        },
        location,
        CoercionPath::root(),
        CoercionPart::Whole,
    )?;
    DirectTransport::new(CoercionShape::Scalar(carrier), vec![piece])
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::test_fixtures::{AggregateFieldInput, AggregateFieldTestSetup};
    use jai_semantic_model::{AggregateKey, AggregateKind, PrimitiveType, TargetSpec, Type};

    use super::*;
    use crate::plan::canonical::ValueKind;
    use crate::test_support::{clang_win64_ir, classifier};

    fn member(name: &str, ty: TypeId) -> AggregateFieldInput {
        (
            name.into(),
            jai_semantic_model::test_fixtures::default_field(ty),
            Vec::new(),
        )
    }

    fn structure(
        types: &mut jai_semantic_model::TypeInterner,
        aggregates: &mut jai_semantic_model::AggregateStore,
        name: &str,
        fingerprint: u64,
        members: Vec<AggregateFieldInput>,
    ) -> TypeId {
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(members);
        types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    }

    #[test]
    fn zero_sized_jai_values_have_no_matching_win64_c_layout() {
        let ir = clang_win64_ir(
            r#"
struct Empty {};
_Static_assert(sizeof(struct Empty) == 4, "MS C empty record size");
struct Empty echo_empty(struct Empty x) { return x; }
"#,
        )
        .unwrap();
        assert!(ir.contains("i32 @echo_empty(i32"), "{ir}");
        let (mut types, mut aggregates) = classifier();
        let empty = structure(&mut types, &mut aggregates, "Empty", 1003, vec![]);
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        let one = [empty];
        for (parameters, returns) in [(&one[..], &[][..]), (&[][..], &one[..])] {
            let signature =
                AbiSignature::c(parameters, returns, crate::CResultPolicy::Default).unwrap();
            assert!(
                matches!(abi.plan(&signature), Err(AbiError::UnsupportedType { ty, message })
                if ty == empty && message.contains("zero-sized"))
            );
        }
        let jai = abi.plan(&AbiSignature::jai(&one, &[], false)).unwrap();
        assert_eq!(jai.canonical().parameters()[0].value().layout().size(), 0);
    }

    #[test]
    fn small_aggregate_direct_and_large_aggregate_caller_copy_match_clang_ir() {
        let ir = clang_win64_ir(
            r#"
typedef unsigned int u32;
struct One { unsigned char x; };
struct Four { unsigned short x, y; };
struct Eight { u32 x, y; };
struct Three { unsigned char x, y, z; };
struct Pair { unsigned long long x, y; };
struct One echo_one(struct One value) { return value; }
struct Four echo_four(struct Four value) { return value; }
struct Eight echo_eight(struct Eight value) { return value; }
struct Three echo_three(struct Three value) { return value; }
struct Pair echo_pair(struct Pair value) { return value; }
void take_array(u32 values[2]) { (void)values; }
"#,
        )
        .unwrap();
        for (symbol, carrier) in [
            ("@echo_one(", "i8"),
            ("@echo_four(", "i32"),
            ("@echo_eight(", "i64"),
            ("@echo_three(", "sret(%struct.Three)"),
            ("@echo_pair(", "sret(%struct.Pair)"),
            ("@take_array(", "ptr noundef"),
        ] {
            assert!(
                ir.lines()
                    .any(|line| line.contains(symbol) && line.contains(carrier)),
                "Clang Win64 IR mismatch for {symbol}: {ir}"
            );
        }

        let (mut types, mut aggregates) = classifier();
        let u16_ty = types.intern(Type::Primitive(PrimitiveType::U16));
        let four = structure(&mut types, &mut aggregates, "Four", 1001, vec![
            member("x", u16_ty),
            member("y", u16_ty),
        ]);
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        let (mut position, mut stack) = (0, 32);
        let direct = assign_parameter(&mut abi, four, &mut position, &mut stack, false).unwrap();
        assert_eq!(direct.parameter.value.layout.size(), 4);
        assert_eq!(direct.parameter.value.kind, ValueKind::Aggregate);
        let ParameterTransport::Direct(direct) = direct.parameter.transport else {
            panic!("4-byte Win64 record should use a direct integer carrier");
        };
        assert_eq!(
            direct.pieces()[0].carrier(),
            AbiScalar::Integer(IntegerWidth::W32)
        );
        assert_eq!(
            direct.pieces()[0].location(),
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(0).unwrap()))
        );
    }

    #[test]
    fn fixed_array_caller_copy_is_inferred_and_variadic_mirrors_include_fixed_floats() {
        let (mut types, aggregates) = classifier();
        let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let array = types.intern(Type::FixedArray {
            element: u32_ty,
            length: 2,
        });
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        let (mut position, mut stack) = (0, 32);
        let fixed = assign_parameter(&mut abi, f32_ty, &mut position, &mut stack, true).unwrap();
        let integer = assign_parameter(&mut abi, u32_ty, &mut position, &mut stack, true).unwrap();
        let tail0 = assign_parameter(&mut abi, f64_ty, &mut position, &mut stack, true).unwrap();
        let tail1 = assign_parameter(&mut abi, f64_ty, &mut position, &mut stack, true).unwrap();
        let fifth = assign_parameter(&mut abi, f64_ty, &mut position, &mut stack, true).unwrap();
        assert_eq!(fixed.float_mirror, Some(ParameterIndex::new(0)));
        assert_eq!(integer.float_mirror, None);
        assert_eq!(tail0.float_mirror, Some(ParameterIndex::new(2)));
        assert_eq!(tail1.float_mirror, Some(ParameterIndex::new(3)));
        assert_eq!(fifth.float_mirror, None);
        let mirrors = [fixed, integer, tail0, tail1]
            .into_iter()
            .filter_map(|assignment| assignment.float_mirror)
            .collect();
        let variadic = variadic_transport(true, 2, mirrors, Vec::new()).unwrap();
        let VariadicTransport::NativeTail(tail) = variadic else {
            panic!("Win64 C variadic call should retain mirror metadata");
        };
        assert_eq!(tail.fixed_parameter_count().get(), 2);
        assert_eq!(tail.win64_float_mirrors(), [
            ParameterIndex::new(0),
            ParameterIndex::new(2),
            ParameterIndex::new(3)
        ]);
        assert_eq!(tail.vector_register_count().get(), 0);

        let (mut position, mut stack) = (0, 32);
        let array_parameter =
            assign_parameter(&mut abi, array, &mut position, &mut stack, false).unwrap();
        let ParameterTransport::Indirect(indirect) = array_parameter.parameter.transport else {
            panic!("Jai fixed-array values use a caller copy on Win64");
        };
        assert_eq!(indirect.purpose(), IndirectPurpose::CCallerCopy);
        assert_eq!(indirect.temporary_alignment().unwrap().get(), 16);
        assert!(matches!(
            indirect.pointer(),
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(_))
        ));
    }

    #[test]
    fn win64_large_result_uses_echoing_sret_and_shifts_argument_slots() {
        let (mut types, mut aggregates) = classifier();
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let triple = structure(&mut types, &mut aggregates, "Win64Triple", 1002, vec![
            member("a", u64_ty),
            member("b", u64_ty),
            member("c", u64_ty),
        ]);
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        let result = assign_return(&mut abi, Some(triple), false).unwrap();
        assert_eq!(result.next_argument_slot, 1);
        let ReturnTransport::Indirect(sret) = result.transport else {
            panic!("24-byte Win64 result should use sret");
        };
        assert_eq!(
            sret.pointer(),
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(0).unwrap()))
        );
        assert_eq!(sret.pointer_echo(), ReturnPointerEcho::EchoPointer);
    }
}
