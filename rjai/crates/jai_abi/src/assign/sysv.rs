use jai_semantic_model::TypeId;

use super::AbiSignature;
use crate::classify::{AbiClassifier, EightbyteClass, SysVTypeClassification};
use crate::plan::canonical::{TypedParameter, TypedValue};
use crate::plan::{
    AbiPhysicalRegister, AbiPiece, Alignment, ByValTransport, CResultTransport, DirectTransport,
    ParameterCount, ParameterTransport, ReturnPointerEcho, ReturnTransport, SysVGpr, SysVXmm,
    SysVXmmCount, TypedAbiLocation, TypedStackSlot, ValueLayout, VariadicTransport, align_up,
};
use crate::{AbiError, CDefaultPromotion};

fn invalid(message: &str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

pub(super) fn plan(
    classifier: &mut AbiClassifier<'_>,
    signature: &AbiSignature<'_>,
) -> Result<crate::plan::AbiPlan, AbiError> {
    let fixed_parameter_count = signature.fixed_parameters().len();
    let fixed_count = u32::try_from(fixed_parameter_count)
        .map_err(|_| invalid("fixed SysV parameter count exceeds the plan range"))?;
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
    let mut integer = return_assignment.next_input_integer;
    let mut sse = 0;
    let mut stack = 0;
    let mut typed_parameters = Vec::with_capacity(fixed_parameter_count + promoted_tail.len());
    for &ty in signature.fixed_parameters().iter().chain(&promoted_tail) {
        typed_parameters.push(assign_parameter(
            classifier,
            ty,
            &mut integer,
            &mut sse,
            &mut stack,
        )?);
    }
    let stack_size = u32::try_from(align_up(stack, 16)?)
        .map_err(|_| invalid("SysV stack area exceeds the plan range"))?;
    let variadic = native_variadic_transport(
        signature.is_variadic(),
        fixed_parameter_count,
        sse,
        promotions,
    )?;
    let typed = crate::plan::canonical::CanonicalAbiPlan::new_c(
        classifier.target,
        None,
        ParameterCount::new(fixed_count),
        typed_parameters,
        return_assignment.values,
        return_assignment.transport,
        variadic,
        stack_size,
    )?;
    Ok(crate::plan::AbiPlan::new_typed(typed))
}

pub(super) fn assign_parameter(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    integer: &mut u8,
    sse: &mut u8,
    stack: &mut u64,
) -> Result<TypedParameter, AbiError> {
    let classification = classifier.classify_sysv_type(ty)?;
    let layout = value_layout(&classification)?;
    let value = TypedValue {
        ty,
        layout,
        kind: classification
            .kind
            .ok_or_else(|| invalid("typed SysV classification omitted its value kind"))?,
    };
    if classification.classes.is_empty()
        || classification
            .classes
            .iter()
            .all(|class| *class == EightbyteClass::NoClass)
    {
        return Ok(TypedParameter {
            value,
            transport: ParameterTransport::Ignore,
        });
    }
    if classification.classes.contains(&EightbyteClass::Memory) {
        return assign_byval(classifier, value, stack);
    }
    let direct = classification
        .direct
        .ok_or_else(|| invalid("direct SysV classes have no carrier shape"))?;
    let integer_needed = count_class(&classification.classes, EightbyteClass::Integer)?;
    let sse_needed = count_class(&classification.classes, EightbyteClass::Sse)?;
    if integer.saturating_add(integer_needed) > SysVGpr::COUNT
        || sse.saturating_add(sse_needed) > SysVXmm::COUNT
    {
        let stack_slot = reserve_stack(layout, stack)?;
        let shape = direct.shape.clone();
        let pieces = build_pieces(direct, |_| Ok(TypedAbiLocation::Stack(stack_slot)))?;
        return Ok(TypedParameter {
            value,
            transport: ParameterTransport::Direct(DirectTransport::new(shape, pieces)?),
        });
    }

    let mut locations = Vec::with_capacity(classification.classes.len());
    for class in &classification.classes {
        let location = match class {
            EightbyteClass::Integer => {
                let register = SysVGpr::new(*integer)?;
                *integer += 1;
                Some(TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(
                    register,
                )))
            },
            EightbyteClass::Sse => {
                let register = SysVXmm::new(*sse)?;
                *sse += 1;
                Some(TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(
                    register,
                )))
            },
            EightbyteClass::NoClass => None,
            EightbyteClass::Memory => {
                return Err(invalid("MEMORY class reached direct SysV assignment"));
            },
        };
        locations.push(location);
    }
    let shape = direct.shape.clone();
    let pieces = build_pieces(direct, |slot| {
        locations
            .get(slot)
            .copied()
            .flatten()
            .ok_or_else(|| invalid("SysV direct carrier has no assigned class location"))
    })?;
    Ok(TypedParameter {
        value,
        transport: ParameterTransport::Direct(DirectTransport::new(shape, pieces)?),
    })
}

fn assign_byval(
    classifier: &mut AbiClassifier<'_>,
    value: TypedValue,
    stack: &mut u64,
) -> Result<TypedParameter, AbiError> {
    let slot = reserve_stack(value.layout, stack)?;
    let alignment = slot.alignment();
    let transfers = classifier.payload_ranges(value.ty)?;
    let byval = ByValTransport::new(value.ty, value.layout, slot, alignment, transfers)?;
    Ok(TypedParameter {
        value,
        transport: ParameterTransport::ByValStack(byval),
    })
}

fn build_pieces(
    direct: crate::classify::SysVDirectClassification,
    mut location_for_slot: impl FnMut(usize) -> Result<TypedAbiLocation, AbiError>,
) -> Result<Vec<AbiPiece>, AbiError> {
    direct
        .pieces
        .into_iter()
        .map(|piece| {
            let slot = piece_slot(&piece)?;
            let location = location_for_slot(slot)?;
            AbiPiece::new(
                piece.fragments,
                piece.carrier,
                direct.extension,
                location,
                piece.path,
                piece.part,
            )
        })
        .collect()
}

fn piece_slot(piece: &crate::classify::SysVPiece) -> Result<usize, AbiError> {
    let mut first = None;
    let mut last = None;
    for fragment in &piece.fragments {
        let range = fragment.source();
        let start = usize::try_from(range.offset().get() / 8)
            .map_err(|_| invalid("SysV source slot exceeds the host index range"))?;
        let end = usize::try_from((range.end() - 1) / 8)
            .map_err(|_| invalid("SysV source slot exceeds the host index range"))?;
        first = Some(first.map_or(start, |previous: usize| previous.min(start)));
        last = Some(last.map_or(end, |previous: usize| previous.max(end)));
    }
    match (first, last) {
        (Some(first), Some(last)) if first == last => Ok(first),
        _ => Err(invalid(
            "one SysV carrier spans multiple source class slots",
        )),
    }
}

fn count_class(classes: &[EightbyteClass], wanted: EightbyteClass) -> Result<u8, AbiError> {
    u8::try_from(classes.iter().filter(|class| **class == wanted).count())
        .map_err(|_| invalid("SysV class count exceeds the register index range"))
}

fn value_layout(classification: &SysVTypeClassification) -> Result<ValueLayout, AbiError> {
    Ok(ValueLayout::new(
        classification.size,
        Alignment::new(classification.align)?,
    ))
}

pub(super) fn reserve_stack(
    layout: ValueLayout,
    stack: &mut u64,
) -> Result<TypedStackSlot, AbiError> {
    let alignment = layout.alignment().get().max(8);
    let offset = align_up(*stack, alignment)?;
    let size = layout.size().max(1);
    let allocated = align_up(layout.size().max(8), 8)?;
    *stack = offset
        .checked_add(allocated)
        .ok_or_else(|| invalid("SysV stack area overflows"))?;
    TypedStackSlot::new(offset, size, alignment)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SysVReturnAssignment {
    pub values: Vec<TypedValue>,
    pub transport: ReturnTransport,
    pub next_input_integer: u8,
}

pub(super) fn assign_return(
    classifier: &mut AbiClassifier<'_>,
    result: Option<TypeId>,
    forced_sret: bool,
) -> Result<SysVReturnAssignment, AbiError> {
    let Some(ty) = result else {
        return Ok(SysVReturnAssignment {
            values: Vec::new(),
            transport: ReturnTransport::Void,
            next_input_integer: 0,
        });
    };

    let classification = classifier.classify_sysv_type(ty)?;
    let layout = value_layout(&classification)?;
    let value = TypedValue {
        ty,
        layout,
        kind: classification
            .kind
            .ok_or_else(|| invalid("typed SysV classification omitted its value kind"))?,
    };
    if !forced_sret && layout.size() == 0 && classifier.is_empty_record(ty)? {
        return Ok(SysVReturnAssignment {
            values: vec![value],
            transport: ReturnTransport::Void,
            next_input_integer: 0,
        });
    }
    if forced_sret || classification.classes.contains(&EightbyteClass::Memory) {
        let pointer = TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0)?));
        let result = CResultTransport::new(
            ty,
            layout,
            pointer,
            layout.alignment(),
            ReturnPointerEcho::EchoPointer,
        )?;
        return Ok(SysVReturnAssignment {
            values: vec![value],
            transport: ReturnTransport::Indirect(result),
            next_input_integer: 1,
        });
    }
    let direct = classification
        .direct
        .ok_or_else(|| invalid("direct SysV result has no carrier shape"))?;
    let shape = direct.shape.clone();
    let mut integer = 0;
    let mut sse = 0;
    let locations = return_locations(&classification.classes, &mut integer, &mut sse)?;
    let pieces = build_pieces(direct, |slot| {
        locations
            .get(slot)
            .copied()
            .flatten()
            .ok_or_else(|| invalid("SysV return carrier has no assigned register"))
    })?;
    Ok(SysVReturnAssignment {
        values: vec![value],
        transport: ReturnTransport::Direct(DirectTransport::new(shape, pieces)?),
        next_input_integer: 0,
    })
}

fn return_locations(
    classes: &[EightbyteClass],
    integer: &mut u8,
    sse: &mut u8,
) -> Result<Vec<Option<TypedAbiLocation>>, AbiError> {
    classes
        .iter()
        .map(|class| match class {
            EightbyteClass::Integer => {
                let register = SysVGpr::new(*integer)?;
                *integer += 1;
                Ok(Some(TypedAbiLocation::Register(
                    AbiPhysicalRegister::SysVGpr(register),
                )))
            },
            EightbyteClass::Sse => {
                let register = SysVXmm::new(*sse)?;
                *sse += 1;
                Ok(Some(TypedAbiLocation::Register(
                    AbiPhysicalRegister::SysVXmm(register),
                )))
            },
            EightbyteClass::NoClass => Ok(None),
            EightbyteClass::Memory => Err(invalid(
                "MEMORY class reached direct SysV return assignment",
            )),
        })
        .collect()
}

pub(super) fn native_variadic_transport(
    variadic: bool,
    fixed_parameter_count: usize,
    vector_register_count: u8,
    promotions: Vec<CDefaultPromotion>,
) -> Result<VariadicTransport, AbiError> {
    if !variadic {
        if !promotions.is_empty() {
            return Err(invalid(
                "nonvariadic SysV signature has C default-promotion records",
            ));
        }
        return Ok(VariadicTransport::None);
    }
    let fixed_parameter_count = u32::try_from(fixed_parameter_count)
        .map_err(|_| invalid("fixed SysV parameter count exceeds the plan range"))?;
    let vector_register_count = SysVXmmCount::new(vector_register_count.min(8))?;
    Ok(VariadicTransport::NativeTail(
        crate::plan::NativeVariadicTail::new(
            ParameterCount::new(fixed_parameter_count),
            vector_register_count,
            Vec::new(),
            promotions,
        )?,
    ))
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::test_fixtures::{AggregateFieldInput, AggregateFieldTestSetup};
    use jai_semantic_model::{AggregateKey, AggregateKind, PrimitiveType, TargetSpec, Type};

    use super::*;
    use crate::plan::canonical::ValueKind;
    use crate::plan::{AbiScalar, CoercionShape, ReturnPointerEcho};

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
    fn assigns_mixed_sysv_carriers_to_their_register_classes() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let pair = structure(&mut types, &mut aggregates, "MixedRegisterPair", 901, vec![
            member("integer", u64_ty),
            member("floating", f64_ty),
        ]);
        let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
        let (mut integer, mut sse, mut stack) = (0, 0, 0);
        let parameter =
            assign_parameter(&mut classifier, pair, &mut integer, &mut sse, &mut stack).unwrap();
        assert_eq!(parameter.value.kind, ValueKind::Aggregate);
        assert_eq!((integer, sse, stack), (1, 1, 0));
        let ParameterTransport::Direct(direct) = parameter.transport else {
            panic!("mixed two-class aggregate should be direct");
        };
        assert_eq!(direct.pieces().len(), 2);
        assert_eq!(
            direct.pieces()[0].location(),
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap()))
        );
        assert_eq!(
            direct.pieces()[1].location(),
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(SysVXmm::new(0).unwrap()))
        );
    }

    #[test]
    fn register_exhaustion_keeps_a_grouped_vector_in_one_stack_object() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let pair = structure(&mut types, &mut aggregates, "StackedFloatPair", 902, vec![
            member("low", f32_ty),
            member("high", f32_ty),
        ]);
        let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
        let (mut integer, mut sse, mut stack) = (0, 8, 0);
        let parameter =
            assign_parameter(&mut classifier, pair, &mut integer, &mut sse, &mut stack).unwrap();
        assert_eq!((integer, sse, stack), (0, 8, 8));
        let ParameterTransport::Direct(direct) = parameter.transport else {
            panic!("register-exhausted direct aggregate should retain its carrier shape");
        };
        assert_eq!(direct.shape(), &CoercionShape::Vector2Float32);
        assert_eq!(direct.pieces().len(), 2);
        assert_eq!(direct.pieces()[0].location(), direct.pieces()[1].location());
        assert!(matches!(
            direct.pieces()[0].location(),
            TypedAbiLocation::Stack(_)
        ));
    }

    #[test]
    fn memory_class_byval_transfers_merge_fields_but_omit_padding() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let record = structure(
            &mut types,
            &mut aggregates,
            "PaddedMemoryRecord",
            903,
            vec![
                member("tag", u8_ty),
                member("real", f64_ty),
                member("tail", u8_ty),
            ],
        );
        let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
        let (mut integer, mut sse, mut stack) = (0, 0, 0);
        let parameter =
            assign_parameter(&mut classifier, record, &mut integer, &mut sse, &mut stack).unwrap();
        assert_eq!((integer, sse), (0, 0));
        assert_eq!(stack, 24);
        let ParameterTransport::ByValStack(byval) = parameter.transport else {
            panic!("three-class aggregate should use a byval stack copy");
        };
        assert_eq!(
            byval
                .transfers()
                .iter()
                .map(|range| (range.offset().get(), range.size().get()))
                .collect::<Vec<_>>(),
            vec![(0, 1), (8, 9)]
        );
    }

    #[test]
    fn assigns_direct_and_sret_results_in_their_own_register_namespace() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let triple = structure(&mut types, &mut aggregates, "SretTriple", 904, vec![
            member("a", u64_ty),
            member("b", u64_ty),
            member("c", u64_ty),
        ]);
        let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
        let direct = assign_return(&mut classifier, Some(u64_ty), false).unwrap();
        assert_eq!(direct.next_input_integer, 0);
        let ReturnTransport::Direct(direct_value) = direct.transport else {
            panic!("single s64 result should be returned directly");
        };
        assert_eq!(
            direct_value.pieces()[0].location(),
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap()))
        );
        assert_eq!(
            direct.values[0].kind,
            ValueKind::Scalar(AbiScalar::Integer(crate::plan::IntegerWidth::W64))
        );

        let float = assign_return(&mut classifier, Some(f64_ty), false).unwrap();
        let ReturnTransport::Direct(float_value) = float.transport else {
            panic!("single f64 result should be returned directly");
        };
        assert_eq!(
            float_value.pieces()[0].location(),
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(SysVXmm::new(0).unwrap()))
        );

        let indirect = assign_return(&mut classifier, Some(triple), false).unwrap();
        assert_eq!(indirect.next_input_integer, 1);
        let ReturnTransport::Indirect(result) = indirect.transport else {
            panic!("24-byte result must use sret");
        };
        assert_eq!(
            result.pointer(),
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap()))
        );
        assert_eq!(result.pointer_echo(), ReturnPointerEcho::EchoPointer);
    }

    #[test]
    fn empty_c_record_result_is_void_without_a_synthetic_carrier() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let empty = structure(&mut types, &mut aggregates, "EmptyCResult", 905, Vec::new());
        let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
        let assigned = assign_return(&mut classifier, Some(empty), false).unwrap();
        assert!(matches!(&assigned.transport, ReturnTransport::Void));
        assert_eq!(assigned.values.len(), 1);
        assert_eq!(assigned.values[0].layout.size(), 0);
        assert_eq!(assigned.next_input_integer, 0);

        let returns = [empty];
        let signature = AbiSignature::c(&[], &returns, crate::CResultPolicy::Default).unwrap();
        let plan = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64())
            .plan(&signature)
            .unwrap();
        assert!(matches!(
            plan.canonical().return_transport(),
            ReturnTransport::Void
        ));
        assert_eq!(plan.canonical().returns().len(), 1);
    }

    #[test]
    fn native_variadic_transport_retains_fixed_boundary_and_xmm_count() {
        let transport = native_variadic_transport(true, 4, 8, Vec::new()).unwrap();
        let VariadicTransport::NativeTail(tail) = transport else {
            panic!("SysV C variadic call should record its native tail");
        };
        assert_eq!(tail.fixed_parameter_count().get(), 4);
        assert_eq!(tail.vector_register_count().get(), 8);
        assert!(matches!(
            native_variadic_transport(false, 4, 8, Vec::new()).unwrap(),
            VariadicTransport::None
        ));
    }
}
