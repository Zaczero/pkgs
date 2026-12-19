use jai_semantic_model::{CallingConvention, TargetAbi, TypeId};

use super::AbiSignature;
use crate::classify::{AbiClassifier, WasmPassing, WasmTypeClassification};
use crate::plan::canonical::{CanonicalAbiPlan, TypedParameter, TypedValue};
use crate::plan::{
    AbiByteRange, AbiPiece, AbiScalar, AbiSourceFragment, Alignment, ByteOffset, CResultTransport,
    CoercionPart, CoercionPath, DirectTransport, Extension, IndirectPurpose, IndirectTransport,
    IntegerWidth, ParameterCount, ParameterIndex, ParameterTransport, ReturnPointerEcho,
    ReturnTransport, TypedAbiLocation, ValueLayout, VariadicBuffer, VariadicBufferEntry,
    VariadicBufferEntryKind, VariadicTransport, align_up,
};
use crate::{AbiError, CDefaultPromotion};

fn invalid(message: &str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

pub(super) fn plan(
    classifier: &mut AbiClassifier<'_>,
    signature: &AbiSignature<'_>,
) -> Result<CanonicalAbiPlan, AbiError> {
    if classifier.target.abi() != TargetAbi::Wasm
        || signature.convention() != CallingConvention::C
        || signature.has_context()
    {
        return Err(invalid(
            "wasm C planner requires a context-free C signature",
        ));
    }
    super::validate_c_signature(
        signature.returns(),
        if signature.forces_sret() {
            super::CResultPolicy::ForceSret
        } else {
            super::CResultPolicy::Default
        },
    )?;
    if signature.is_variadic() && !signature.has_separate_variadic_actuals() {
        return Err(invalid(
            "wasm C variadic planning requires a separate actual tail",
        ));
    }

    let result = signature.returns().first().copied();
    let (returns, return_transport, mut next_parameter) =
        assign_return(classifier, result, signature.forces_sret())?;
    let mut parameters = Vec::with_capacity(signature.fixed_parameters().len());
    for &ty in signature.fixed_parameters() {
        parameters.push(assign_parameter(classifier, ty, &mut next_parameter)?);
    }

    let promotions = signature
        .variadic_actuals()
        .iter()
        .map(|&ty| classifier.c_default_promotion(ty))
        .collect::<Result<Vec<_>, _>>()?;
    let variadic = if signature.is_variadic() {
        let mut entries = Vec::with_capacity(promotions.len());
        let mut offset = 0_u64;
        let mut buffer_alignment = 1_u64;
        for promotion in promotions {
            let entry =
                assign_variadic_entry(classifier, promotion, &mut offset, &mut buffer_alignment)?;
            entries.push(entry);
        }
        let layout = ValueLayout::new(offset, Alignment::new(buffer_alignment)?);
        let pointer = wasm_parameter(next_parameter)?;
        VariadicTransport::WasmBuffer(VariadicBuffer::new(entries, layout, pointer)?)
    } else {
        VariadicTransport::None
    };

    CanonicalAbiPlan::new_c(
        classifier.target,
        None,
        ParameterCount::new(
            u32::try_from(signature.fixed_parameters().len())
                .map_err(|_| invalid("fixed wasm parameter count exceeds the plan range"))?,
        ),
        parameters,
        returns,
        return_transport,
        variadic,
        0,
    )
}

fn assign_return(
    classifier: &mut AbiClassifier<'_>,
    result: Option<TypeId>,
    forced_sret: bool,
) -> Result<(Vec<TypedValue>, ReturnTransport, usize), AbiError> {
    let Some(ty) = result else {
        return Ok((Vec::new(), ReturnTransport::Void, 0));
    };
    let classification = classifier.classify_wasm_type(ty)?;
    let value = classification.value;
    match &classification.passing {
        WasmPassing::Ignore if !forced_sret => Ok((vec![value], ReturnTransport::Void, 0)),
        WasmPassing::Direct { scalar, .. }
            if !forced_sret && *scalar != AbiScalar::Integer(IntegerWidth::W128) =>
        {
            let direct = direct_transport(&classification, wasm_result())?;
            Ok((vec![value], ReturnTransport::Direct(direct), 0))
        },
        WasmPassing::Direct { .. } | WasmPassing::Indirect | WasmPassing::Ignore => {
            let pointer = wasm_parameter(0)?;
            let result = CResultTransport::new(
                ty,
                value.layout(),
                pointer,
                value.layout().alignment(),
                ReturnPointerEcho::Void,
            )?;
            Ok((vec![value], ReturnTransport::Indirect(result), 1))
        },
    }
}

fn assign_parameter(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    next_parameter: &mut usize,
) -> Result<TypedParameter, AbiError> {
    let classification = classifier.classify_wasm_type(ty)?;
    let value = classification.value;
    let transport = match &classification.passing {
        WasmPassing::Ignore => ParameterTransport::Ignore,
        WasmPassing::Direct { .. } => ParameterTransport::Direct(direct_transport(
            &classification,
            wasm_parameter(*next_parameter)?,
        )?),
        WasmPassing::Indirect => {
            let pointer = wasm_parameter(*next_parameter)?;
            let indirect = IndirectTransport::new(
                ty,
                value.layout(),
                pointer,
                IndirectPurpose::CCallerCopyByVal,
                Some(value.layout().alignment()),
            )?;
            ParameterTransport::Indirect(indirect)
        },
    };
    *next_parameter = (*next_parameter)
        .checked_add(parameter_count(&classification)?)
        .ok_or_else(|| invalid("wasm parameter index overflows"))?;
    Ok(TypedParameter { value, transport })
}

fn parameter_count(classification: &WasmTypeClassification) -> Result<usize, AbiError> {
    match &classification.passing {
        WasmPassing::Ignore => Ok(0),
        WasmPassing::Direct { scalar, .. } if *scalar == AbiScalar::Integer(IntegerWidth::W128) => {
            Ok(2)
        },
        WasmPassing::Direct { .. } | WasmPassing::Indirect => Ok(1),
    }
}

fn direct_transport(
    classification: &WasmTypeClassification,
    first_location: TypedAbiLocation,
) -> Result<DirectTransport, AbiError> {
    let WasmPassing::Direct {
        shape,
        scalar,
        extension,
        source_offset,
        source_size,
    } = &classification.passing
    else {
        return Err(invalid("non-direct wasm value has no direct transport"));
    };
    let pieces = if *scalar == AbiScalar::Integer(IntegerWidth::W128) {
        let first_index = match first_location {
            TypedAbiLocation::WasmParameter(index) => index.index(),
            _ => return Err(invalid("wasm i128 parameter has no parameter index")),
        };
        (0_u32..2)
            .map(|index| {
                let offset = u64::from(index) * 8;
                let part = if index == 0 {
                    CoercionPart::Low
                } else {
                    CoercionPart::High
                };
                AbiPiece::new(
                    vec![AbiSourceFragment::new(
                        AbiByteRange::within(offset, 8, classification.value.layout().size())?,
                        ByteOffset::new(0),
                    )],
                    AbiScalar::Integer(IntegerWidth::W64),
                    Extension::None,
                    wasm_parameter(
                        usize::try_from(first_index)
                            .map_err(|_| invalid("wasm parameter index exceeds host range"))?
                            + index as usize,
                    )?,
                    CoercionPath::root(),
                    part,
                )
            })
            .collect::<Result<Vec<_>, AbiError>>()?
    } else {
        vec![AbiPiece::new(
            vec![AbiSourceFragment::new(
                AbiByteRange::within(
                    *source_offset,
                    *source_size,
                    classification.value.layout().size(),
                )?,
                ByteOffset::new(0),
            )],
            *scalar,
            *extension,
            first_location,
            CoercionPath::root(),
            CoercionPart::Whole,
        )?]
    };
    DirectTransport::new(shape.clone(), pieces)
}

fn assign_variadic_entry(
    classifier: &mut AbiClassifier<'_>,
    promotion: CDefaultPromotion,
    offset: &mut u64,
    buffer_alignment: &mut u64,
) -> Result<VariadicBufferEntry, AbiError> {
    let classification = classifier.classify_wasm_type(promotion.promoted_type())?;
    let (size, alignment, kind) = match &classification.passing {
        WasmPassing::Direct { scalar, .. } => (
            scalar.byte_size(classifier.target.pointer_size()),
            classification.value.layout().alignment(),
            VariadicBufferEntryKind::Scalar {
                scalar: *scalar,
                extension: Extension::None,
            },
        ),
        WasmPassing::Indirect => {
            let layout = classification.value.layout();
            (
                8,
                Alignment::new(8)?,
                VariadicBufferEntryKind::AggregatePointer {
                    pointee: promotion.promoted_type(),
                    layout,
                    copy_alignment: layout.alignment(),
                },
            )
        },
        WasmPassing::Ignore => {
            return VariadicBufferEntry::new(
                promotion,
                None,
                Alignment::new(1)?,
                VariadicBufferEntryKind::Ignored,
            );
        },
    };
    let aligned_offset = align_up(*offset, alignment.get())?;
    let representation = AbiByteRange::within(aligned_offset, size, u64::MAX)?;
    *offset = representation.end();
    *buffer_alignment = (*buffer_alignment).max(alignment.get());
    VariadicBufferEntry::new(promotion, Some(representation), alignment, kind)
}

fn wasm_parameter(index: usize) -> Result<TypedAbiLocation, AbiError> {
    Ok(TypedAbiLocation::WasmParameter(ParameterIndex::new(
        u32::try_from(index).map_err(|_| invalid("wasm parameter index exceeds the plan range"))?,
    )))
}

const fn wasm_result() -> TypedAbiLocation {
    TypedAbiLocation::WasmResult
}

#[cfg(test)]
#[path = "wasm/variadic_tests.rs"]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod variadic_tests;

#[cfg(test)]
mod tests {
    use jai_semantic_model::test_fixtures::{AggregateFieldInput, AggregateFieldTestSetup};
    use jai_semantic_model::{
        AggregateKey, AggregateKind, AggregateMemberLayout, PrimitiveType, Target, TargetSpec,
        Type, TypeInterner,
    };

    use super::*;
    use crate::CResultPolicy;
    use crate::plan::{
        AbiOperandRole, CoercionPart, IndirectPurpose, IntegerWidth, VariadicBufferEntryKind,
    };

    fn member(name: &str, ty: TypeId) -> AggregateFieldInput {
        (
            name.into(),
            jai_semantic_model::test_fixtures::default_field(ty),
            Vec::new(),
        )
    }

    fn aggregate(
        types: &mut TypeInterner,
        aggregates: &mut jai_semantic_model::AggregateStore,
        name: &str,
        kind: AggregateKind,
        fingerprint: u64,
        members: Vec<AggregateFieldInput>,
    ) -> TypeId {
        let definition = aggregates.declare(AggregateKey {
            kind,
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

    fn over_aligned_singleton(
        types: &mut TypeInterner,
        aggregates: &mut jai_semantic_model::AggregateStore,
        member_ty: TypeId,
    ) -> TypeId {
        let ty = aggregate(
            types,
            aggregates,
            "WasmOverAlignedSingleton",
            AggregateKind::Struct,
            3006,
            vec![member("value", member_ty)],
        );
        let record = types.get_shared(ty).unwrap();
        let Type::Aggregate { definition, .. } = record.as_ref() else {
            unreachable!();
        };
        aggregates
            .get_mut(*definition)
            .unwrap()
            .update_test_field("value", |field| {
                field.layout = AggregateMemberLayout {
                    alignment: Some(8),
                    placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                }
            });
        ty
    }

    fn classifier<'a>(
        types: &'a TypeInterner,
        aggregates: &'a jai_semantic_model::AggregateStore,
    ) -> AbiClassifier<'a> {
        AbiClassifier::new(types, aggregates, TargetSpec::of(Target::Wasm64))
    }

    fn direct(parameter: &TypedParameter) -> &DirectTransport {
        let ParameterTransport::Direct(direct) = parameter.transport() else {
            panic!("parameter should use a direct wasm carrier");
        };
        direct
    }

    #[test]
    fn wasm_scalar_extensions_and_i128_words_use_exact_parameter_indices() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
        let s8_ty = types.intern(Type::Primitive(PrimitiveType::S8));
        let u16_ty = types.intern(Type::Primitive(PrimitiveType::U16));
        let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
        let s128_ty = types.intern(Type::Primitive(PrimitiveType::S128));
        let pointer_ty = types.intern(Type::Pointer {
            pointee: u32_ty,
            typed: true,
        });
        let fixed = [bool_ty, s8_ty, u16_ty, pointer_ty, s128_ty];
        let mut classifier = classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[bool_ty], CResultPolicy::Default).unwrap(),
        )
        .unwrap();

        let bool_piece = &direct(&planned.parameters()[0]).pieces()[0];
        assert_eq!(bool_piece.carrier(), AbiScalar::Integer(IntegerWidth::W1));
        assert_eq!(bool_piece.extension(), Extension::Zero);
        assert_eq!(
            bool_piece.location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(0))
        );

        let signed_piece = &direct(&planned.parameters()[1]).pieces()[0];
        assert_eq!(signed_piece.extension(), Extension::Sign);
        assert_eq!(signed_piece.carrier(), AbiScalar::Integer(IntegerWidth::W8));
        assert_eq!(
            signed_piece.location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(1))
        );

        let unsigned_piece = &direct(&planned.parameters()[2]).pieces()[0];
        assert_eq!(unsigned_piece.extension(), Extension::Zero);
        assert_eq!(
            unsigned_piece.location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(2))
        );

        assert_eq!(
            direct(&planned.parameters()[3]).pieces()[0].carrier(),
            AbiScalar::Pointer
        );
        assert_eq!(
            direct(&planned.parameters()[3]).pieces()[0].location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(3))
        );
        let wide_pieces = direct(&planned.parameters()[4]).pieces();
        assert_eq!(wide_pieces.len(), 2);
        assert_eq!(wide_pieces[0].part(), CoercionPart::Low);
        assert_eq!(wide_pieces[1].part(), CoercionPart::High);
        assert_eq!(
            wide_pieces[0].location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(4))
        );
        assert_eq!(
            wide_pieces[1].location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(5))
        );
        assert!(matches!(
            planned.return_transport(),
            ReturnTransport::Direct(result)
                if result.pieces()[0].carrier() == AbiScalar::Integer(IntegerWidth::W1)
                    && result.pieces()[0].extension() == Extension::Zero
                    && result.pieces()[0].location() == TypedAbiLocation::WasmResult
        ));
        assert_eq!(planned.operands().collect::<Vec<_>>(), vec![
            AbiOperandRole::Parameter(0),
            AbiOperandRole::Parameter(1),
            AbiOperandRole::Parameter(2),
            AbiOperandRole::Parameter(3),
            AbiOperandRole::Parameter(4),
        ]);
    }

    #[test]
    fn wasm_i128_and_forced_results_reserve_parameter_zero_for_sret() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let s128_ty = types.intern(Type::Primitive(PrimitiveType::S128));
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let fixed = [s32_ty];

        let mut classifier = classifier(&types, &aggregates);
        let indirect = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[s128_ty], CResultPolicy::Default).unwrap(),
        )
        .unwrap();
        let ReturnTransport::Indirect(result) = indirect.return_transport() else {
            panic!("wasm i128 result must use its explicit hidden pointer");
        };
        assert_eq!(
            result.pointer(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(0))
        );
        assert_eq!(
            direct(&indirect.parameters()[0]).pieces()[0].location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(1))
        );
        assert_eq!(indirect.operands().collect::<Vec<_>>(), vec![
            AbiOperandRole::HiddenSret,
            AbiOperandRole::Parameter(0)
        ]);

        let forced = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[f32_ty], CResultPolicy::ForceSret).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            forced.return_transport(),
            ReturnTransport::Indirect(result)
                if result.pointer() == TypedAbiLocation::WasmParameter(ParameterIndex::new(0))
        ));
    }

    #[test]
    fn wasm_empty_singleton_union_and_array_arguments_follow_basic_c_abi() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let empty = aggregate(
            &mut types,
            &mut aggregates,
            "WasmEmpty",
            AggregateKind::Struct,
            3001,
            Vec::new(),
        );
        let singleton = aggregate(
            &mut types,
            &mut aggregates,
            "WasmSingleton",
            AggregateKind::Struct,
            3002,
            vec![member("value", u32_ty)],
        );
        let union = aggregate(
            &mut types,
            &mut aggregates,
            "WasmUnion",
            AggregateKind::Union,
            3003,
            vec![member("integer", u32_ty), member("floating", f32_ty)],
        );
        let array = types.intern(Type::FixedArray {
            element: u32_ty,
            length: 1,
        });
        let over_aligned = over_aligned_singleton(&mut types, &mut aggregates, u32_ty);
        let any = types.intern(Type::Primitive(PrimitiveType::Any));
        let string = types.intern(Type::Primitive(PrimitiveType::String));
        let view = types.intern(Type::ArrayView { element: u32_ty });
        let resizable = types.intern(Type::ResizableArray { element: u32_ty });
        let fixed = [
            empty,
            singleton,
            union,
            array,
            over_aligned,
            any,
            string,
            view,
            resizable,
        ];

        let mut classifier = classifier(&types, &aggregates);
        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        )
        .unwrap();

        assert!(matches!(
            planned.parameters()[0].transport(),
            ParameterTransport::Ignore
        ));
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].location(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(0))
        );
        assert!(matches!(
            planned.parameters()[2].transport(),
            ParameterTransport::Indirect(indirect)
                if indirect.purpose() == IndirectPurpose::CCallerCopyByVal
                    && indirect.pointer() == TypedAbiLocation::WasmParameter(ParameterIndex::new(1))
        ));
        assert!(matches!(
            planned.parameters()[3].transport(),
            ParameterTransport::Indirect(indirect)
                if indirect.purpose() == IndirectPurpose::CCallerCopyByVal
                    && indirect.pointer() == TypedAbiLocation::WasmParameter(ParameterIndex::new(2))
        ));
        for (index, parameter) in planned.parameters()[4..].iter().enumerate() {
            let physical_index = u32::try_from(index + 3).unwrap();
            assert!(matches!(
                parameter.transport(),
                ParameterTransport::Indirect(indirect)
                    if indirect.purpose() == IndirectPurpose::CCallerCopyByVal
                        && indirect.pointer()
                            == TypedAbiLocation::WasmParameter(ParameterIndex::new(physical_index))
            ));
        }
    }

    #[test]
    fn wasm_variadic_buffer_retains_promotions_layout_and_final_pointer() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
        let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let s128_ty = types.intern(Type::Primitive(PrimitiveType::S128));
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let empty = aggregate(
            &mut types,
            &mut aggregates,
            "WasmEmptyVariadic",
            AggregateKind::Struct,
            3005,
            Vec::new(),
        );
        let multi = aggregate(
            &mut types,
            &mut aggregates,
            "WasmVariadicAggregate",
            AggregateKind::Struct,
            3004,
            vec![member("first", u64_ty), member("second", u64_ty)],
        );
        let fixed = [s32_ty];
        let tail = [empty, bool_ty, f32_ty, s128_ty, multi];
        let mut classifier = classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c_variadic(&fixed, &tail, &[], CResultPolicy::Default).unwrap(),
        )
        .unwrap();
        let VariadicTransport::WasmBuffer(buffer) = planned.variadic() else {
            panic!("wasm C variadic call must use a trailing buffer pointer");
        };

        assert_eq!(
            buffer.pointer(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(1))
        );
        assert_eq!(
            buffer.layout(),
            ValueLayout::new(40, Alignment::new(16).unwrap())
        );
        assert_eq!(planned.operands().collect::<Vec<_>>(), vec![
            AbiOperandRole::Parameter(0),
            AbiOperandRole::VariadicBuffer
        ]);

        let entries = buffer.entries();
        assert_eq!(entries.len(), 5);
        assert!(matches!(
            entries[0].kind(),
            VariadicBufferEntryKind::Ignored
        ));
        assert_eq!(entries[0].representation(), None);
        assert_eq!(
            entries[1].promotion().conversion(),
            crate::CDefaultConversion::IntegerToS32 {
                source_bits: 1,
                signed: false,
            }
        );
        assert_eq!(entries[1].representation().unwrap().offset().get(), 0);
        assert_eq!(entries[1].representation().unwrap().size().get(), 4);
        assert_eq!(
            entries[2].promotion().conversion(),
            crate::CDefaultConversion::F32ToF64
        );
        assert_eq!(entries[2].representation().unwrap().offset().get(), 8);
        assert_eq!(entries[3].representation().unwrap().offset().get(), 16);
        assert_eq!(entries[3].representation().unwrap().size().get(), 16);
        assert_eq!(entries[4].representation().unwrap().offset().get(), 32);
        assert!(matches!(
            entries[4].kind(),
            VariadicBufferEntryKind::AggregatePointer { pointee, layout, .. }
                if *pointee == multi && layout.size() == 16
        ));
    }

    #[test]
    fn wasm_empty_variadic_tail_keeps_the_trailing_null_buffer_parameter() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let fixed = [s32_ty];
        let mut classifier = classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c_variadic(&fixed, &[], &[], CResultPolicy::Default).unwrap(),
        )
        .unwrap();

        let VariadicTransport::WasmBuffer(buffer) = planned.variadic() else {
            panic!("empty wasm variadic tail still has a buffer parameter");
        };
        assert!(buffer.entries().is_empty());
        assert_eq!(
            buffer.layout(),
            ValueLayout::new(0, Alignment::new(1).unwrap())
        );
        assert_eq!(
            buffer.pointer(),
            TypedAbiLocation::WasmParameter(ParameterIndex::new(1))
        );
        assert_eq!(planned.operands().collect::<Vec<_>>(), vec![
            AbiOperandRole::Parameter(0),
            AbiOperandRole::VariadicBuffer
        ]);
    }

    #[test]
    fn wasm_owner_planner_rejects_flat_varargs_and_invalid_c_results() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let fixed = [s32_ty, s32_ty];
        let mut classifier = classifier(&types, &aggregates);
        assert!(
            plan(
                &mut classifier,
                &AbiSignature::new(&fixed, &[], CallingConvention::C, false).variadic(true)
            )
            .is_err()
        );
        assert!(
            plan(
                &mut classifier,
                &AbiSignature::new(&fixed, &[s32_ty, s32_ty], CallingConvention::C, false)
            )
            .is_err()
        );
        assert!(
            plan(
                &mut classifier,
                &AbiSignature::new(&fixed, &[], CallingConvention::C, false).forced_sret(true)
            )
            .is_err()
        );
    }
}
