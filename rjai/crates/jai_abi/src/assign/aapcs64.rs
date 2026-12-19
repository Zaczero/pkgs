use jai_semantic_model::{CallingConvention, TargetAbi, TypeId};

use super::{AbiSignature, CResultPolicy};
use crate::AbiError;
use crate::classify::{Aapcs64Hfa, Aapcs64TypeClassification, Aapcs64ValueKind, AbiClassifier};
use crate::plan::canonical::{CanonicalAbiPlan, TypedParameter, TypedValue};
use crate::plan::{
    Aarch64V, Aarch64X, AbiByteRange, AbiPhysicalRegister, AbiPiece, AbiScalar, AbiSourceFragment,
    Alignment, ByteOffset, CResultTransport, CoercionField, CoercionPart, CoercionPath,
    CoercionShape, DirectTransport, Extension, IndirectPurpose, IndirectTransport, IntegerWidth,
    NativeVariadicTail, ParameterCount, ParameterTransport, ReturnPointerEcho, ReturnTransport,
    SysVXmmCount, TypedAbiLocation, TypedStackSlot, VariadicTransport, align_up,
};

fn invalid(message: &str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArgumentConvention {
    Aapcs64,
    WindowsFixed,
    WindowsVariadic,
    DarwinFixed,
    DarwinVariadic,
}

impl ArgumentConvention {
    fn aligns_register_pairs(self) -> bool {
        !matches!(self, Self::DarwinFixed | Self::DarwinVariadic)
    }
}

struct RegisterBanks {
    convention: ArgumentConvention,
    general: u8,
    floating: u8,
    stack: u64,
}

struct CompositeCarrier {
    shape: CoercionShape,
    element: AbiScalar,
    word_count: u8,
    alignment: Alignment,
    split_i128: bool,
}

pub(super) fn plan(
    classifier: &mut AbiClassifier<'_>,
    signature: &AbiSignature<'_>,
) -> Result<CanonicalAbiPlan, AbiError> {
    if !matches!(
        classifier.target.abi(),
        TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64
    ) || signature.convention() != CallingConvention::C
        || signature.has_context()
    {
        return Err(invalid(
            "AAPCS64 C planning requires a context-free ARM64 C signature",
        ));
    }
    super::validate_c_signature(
        signature.returns(),
        if signature.forces_sret() {
            CResultPolicy::ForceSret
        } else {
            CResultPolicy::Default
        },
    )?;
    if signature.is_variadic() && !signature.has_separate_variadic_actuals() {
        return Err(invalid(
            "AAPCS64 C variadic planning requires a separate actual tail",
        ));
    }

    let promotions = signature
        .variadic_actuals()
        .iter()
        .map(|&ty| classifier.c_default_promotion(ty))
        .collect::<Result<Vec<_>, _>>()?;

    let (returns, return_transport) = assign_return(
        classifier,
        signature.returns().first().copied(),
        signature.forces_sret(),
    )?;
    let mut banks = RegisterBanks {
        // Windows treats *all* arguments of a variadic function as an
        // imaginary stack with its first eight slots in x0-x7. Returns
        // still follow the ordinary procedure call standard.
        convention: match classifier.target.abi() {
            TargetAbi::DarwinArm64 => ArgumentConvention::DarwinFixed,
            TargetAbi::WindowsArm64 if signature.is_variadic() => {
                ArgumentConvention::WindowsVariadic
            },
            TargetAbi::WindowsArm64 => ArgumentConvention::WindowsFixed,
            _ => ArgumentConvention::Aapcs64,
        },
        general: 0,
        floating: 0,
        stack: 0,
    };
    let mut parameters = Vec::with_capacity(signature.fixed_parameters().len() + promotions.len());
    for &ty in signature.fixed_parameters() {
        parameters.push(assign_parameter(classifier, ty, &mut banks)?);
    }
    // Apple's va_list is a stack cursor. Close both banks even for a
    // homogeneous float aggregate or a pointer to a caller-owned copy.
    if banks.convention == ArgumentConvention::DarwinFixed && !promotions.is_empty() {
        banks.convention = ArgumentConvention::DarwinVariadic;
        banks.general = 8;
        banks.floating = 8;
    }
    for promotion in &promotions {
        parameters.push(assign_parameter(
            classifier,
            promotion.promoted_type(),
            &mut banks,
        )?);
    }

    let variadic = if signature.is_variadic() {
        VariadicTransport::NativeTail(NativeVariadicTail::new(
            ParameterCount::new(
                u32::try_from(signature.fixed_parameters().len())
                    .map_err(|_| invalid("fixed AAPCS64 parameter count exceeds the plan range"))?,
            ),
            SysVXmmCount::new(0)?,
            Vec::new(),
            promotions,
        )?)
    } else {
        VariadicTransport::None
    };
    let stack_size = u32::try_from(align_up(banks.stack, 16)?)
        .map_err(|_| invalid("AAPCS64 stack area exceeds the plan range"))?;
    CanonicalAbiPlan::new_c(
        classifier.target,
        None,
        ParameterCount::new(
            u32::try_from(signature.fixed_parameters().len())
                .map_err(|_| invalid("fixed AAPCS64 parameter count exceeds the plan range"))?,
        ),
        parameters,
        returns,
        return_transport,
        variadic,
        stack_size,
    )
}

fn assign_return(
    classifier: &mut AbiClassifier<'_>,
    result: Option<TypeId>,
    forced_sret: bool,
) -> Result<(Vec<TypedValue>, ReturnTransport), AbiError> {
    let Some(ty) = result else {
        return Ok((Vec::new(), ReturnTransport::Void));
    };
    let classification = classifier.classify_aapcs64_type(ty, true)?;
    let value = classification.value;
    if forced_sret
        || matches!(classification.kind, Aapcs64ValueKind::Composite) && value.layout().size() > 16
    {
        return Ok((
            vec![value],
            ReturnTransport::Indirect(CResultTransport::new(
                ty,
                value.layout(),
                aapcs64_x(8)?,
                value.layout().alignment(),
                ReturnPointerEcho::Void,
            )?),
        ));
    }

    let transport = match classification.kind {
        Aapcs64ValueKind::Ignore => ReturnTransport::Void,
        Aapcs64ValueKind::Scalar(scalar, extension) => {
            ReturnTransport::Direct(scalar_return(value, scalar, extension)?)
        },
        Aapcs64ValueKind::Hfa(hfa) => ReturnTransport::Direct(hfa_return(value, hfa)?),
        Aapcs64ValueKind::Composite => {
            ReturnTransport::Direct(composite_return(classifier, &classification)?)
        },
    };
    Ok((vec![value], transport))
}

fn assign_parameter(
    classifier: &mut AbiClassifier<'_>,
    ty: TypeId,
    banks: &mut RegisterBanks,
) -> Result<TypedParameter, AbiError> {
    let classification = classifier
        .classify_aapcs64_type(ty, banks.convention != ArgumentConvention::WindowsVariadic)?;
    let value = classification.value;
    let transport = match classification.kind {
        Aapcs64ValueKind::Ignore => ParameterTransport::Ignore,
        Aapcs64ValueKind::Scalar(scalar, extension) => {
            assign_scalar(value, scalar, extension, banks)?
        },
        Aapcs64ValueKind::Hfa(hfa) => assign_hfa(value, hfa, banks)?,
        Aapcs64ValueKind::Composite if value.layout().size() > 16 => {
            let pointer = assign_general_pointer(banks)?;
            ParameterTransport::Indirect(IndirectTransport::new(
                ty,
                value.layout(),
                pointer,
                IndirectPurpose::CCallerCopy,
                Some(value.layout().alignment()),
            )?)
        },
        Aapcs64ValueKind::Composite => assign_composite(classifier, &classification, banks)?,
    };
    Ok(TypedParameter { value, transport })
}

fn assign_scalar(
    value: TypedValue,
    scalar: AbiScalar,
    extension: Extension,
    banks: &mut RegisterBanks,
) -> Result<ParameterTransport, AbiError> {
    if scalar == AbiScalar::Integer(IntegerWidth::W128) {
        if banks.convention.aligns_register_pairs() {
            banks.general = align_general_to_even(banks.general)?;
        }
        if banks.general < 7 {
            let first = banks.general;
            banks.general += 2;
            return Ok(ParameterTransport::Direct(i128_transport(
                value,
                aapcs64_x(first)?,
                aapcs64_x(first + 1)?,
            )?));
        }
        banks.general = 8;
        let slot = reserve_stack(banks, 16, Alignment::new(16)?)?;
        return Ok(ParameterTransport::Direct(i128_transport(
            value,
            TypedAbiLocation::Stack(slot),
            TypedAbiLocation::Stack(slot),
        )?));
    }

    let location = match scalar.register_class() {
        crate::plan::RegisterClass::FloatingPoint
            if banks.convention == ArgumentConvention::WindowsVariadic =>
        {
            if banks.general < 8 {
                let piece =
                    AbiPiece::windows_arm64_variadic_float(scalar, Aarch64X::new(banks.general)?)?;
                banks.general += 1;
                return Ok(ParameterTransport::Direct(DirectTransport::new(
                    CoercionShape::Scalar(scalar),
                    vec![piece],
                )?));
            }
            TypedAbiLocation::Stack(crate::plan::arm64_scalar_slot(
                &mut banks.stack,
                value.layout(),
                false,
            )?)
        },
        crate::plan::RegisterClass::FloatingPoint if banks.floating < 8 => {
            let location = aapcs64_v(banks.floating)?;
            banks.floating += 1;
            location
        },
        crate::plan::RegisterClass::GeneralPurpose if banks.general < 8 => {
            let location = aapcs64_x(banks.general)?;
            banks.general += 1;
            location
        },
        _ => TypedAbiLocation::Stack(crate::plan::arm64_scalar_slot(
            &mut banks.stack,
            value.layout(),
            banks.convention == ArgumentConvention::DarwinFixed,
        )?),
    };
    Ok(ParameterTransport::Direct(scalar_transport(
        value, scalar, extension, location,
    )?))
}

fn i128_transport(
    value: TypedValue,
    low_location: TypedAbiLocation,
    high_location: TypedAbiLocation,
) -> Result<DirectTransport, AbiError> {
    let shape = CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W128));
    let pieces = [
        (0, CoercionPart::Low, low_location),
        (8, CoercionPart::High, high_location),
    ]
    .into_iter()
    .map(|(offset, part, location)| {
        AbiPiece::new(
            vec![AbiSourceFragment::new(
                AbiByteRange::within(offset, 8, value.layout().size())?,
                ByteOffset::new(0),
            )],
            AbiScalar::Integer(IntegerWidth::W64),
            Extension::None,
            location,
            CoercionPath::root(),
            part,
        )
    })
    .collect::<Result<Vec<_>, _>>()?;
    DirectTransport::new(shape, pieces)
}

fn assign_hfa(
    value: TypedValue,
    hfa: Aapcs64Hfa,
    banks: &mut RegisterBanks,
) -> Result<ParameterTransport, AbiError> {
    let count = hfa.count.get();
    let scalar_size = hfa.element.byte_size(8);
    let shape = CoercionShape::array(hfa.element, count)?;
    let locations = if u32::from(banks.floating) + count <= 8 {
        let first = banks.floating;
        banks.floating += u8::try_from(count)
            .map_err(|_| invalid("AAPCS64 HFA register count exceeds its bank"))?;
        (0..count)
            .map(|index| {
                let index = u8::try_from(index)
                    .map_err(|_| invalid("AAPCS64 HFA lane exceeds its register bank"))?;
                aapcs64_v(
                    first
                        .checked_add(index)
                        .ok_or_else(|| invalid("AAPCS64 HFA register index overflows"))?,
                )
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        banks.floating = 8;
        // Darwin carries the contiguous lane array without alignstack;
        // fixed arguments pack at element alignment, even after a float.
        let (size, alignment) = match banks.convention {
            ArgumentConvention::DarwinFixed => {
                (value.layout().size(), Alignment::new(scalar_size)?)
            },
            ArgumentConvention::DarwinVariadic | ArgumentConvention::WindowsFixed => {
                (align_up(value.layout().size(), 8)?, Alignment::new(8)?)
            },
            ArgumentConvention::WindowsVariadic => {
                return Err(invalid(
                    "Windows ARM64 variadic arguments cannot use HFA transport",
                ));
            },
            ArgumentConvention::Aapcs64 => (
                align_up(value.layout().size(), 8)?,
                aapcs64_hfa_alignment(hfa.argument_alignment)?,
            ),
        };
        let slot = reserve_stack(banks, size, alignment)?;
        vec![TypedAbiLocation::Stack(slot); count as usize]
    };
    let pieces = locations
        .into_iter()
        .enumerate()
        .map(|(index, location)| {
            let offset = u64::try_from(index)
                .ok()
                .and_then(|index| index.checked_mul(scalar_size))
                .ok_or_else(|| invalid("AAPCS64 HFA source offset overflows"))?;
            AbiPiece::new(
                vec![AbiSourceFragment::new(
                    AbiByteRange::within(offset, scalar_size, value.layout().size())?,
                    ByteOffset::new(0),
                )],
                hfa.element,
                Extension::None,
                location,
                CoercionPath::root().child(
                    u32::try_from(index)
                        .map_err(|_| invalid("AAPCS64 HFA lane exceeds the plan range"))?,
                ),
                CoercionPart::Whole,
            )
        })
        .collect::<Result<Vec<_>, AbiError>>()?;
    Ok(ParameterTransport::Direct(
        if banks.convention == ArgumentConvention::Aapcs64 {
            DirectTransport::aapcs64_hfa(
                shape,
                pieces,
                aapcs64_hfa_alignment(hfa.argument_alignment)?,
            )?
        } else {
            DirectTransport::new(shape, pieces)?
        },
    ))
}

fn assign_composite(
    classifier: &mut AbiClassifier<'_>,
    classification: &Aapcs64TypeClassification,
    banks: &mut RegisterBanks,
) -> Result<ParameterTransport, AbiError> {
    let value = classification.value;
    let mut carrier = composite_carrier(classification)?;
    if banks.convention.aligns_register_pairs() && carrier.alignment.get() == 16 {
        banks.general = align_general_to_even(banks.general)?;
    }
    let locations = if u32::from(banks.general) + u32::from(carrier.word_count) <= 8 {
        let first = banks.general;
        banks.general += carrier.word_count;
        (0..carrier.word_count)
            .map(|index| aapcs64_x(first + index))
            .collect::<Result<Vec<_>, _>>()?
    } else if banks.convention == ArgumentConvention::WindowsVariadic && banks.general == 7 {
        // LLVM 20-23 put an entire array on the stack here (llvm#231215).
        // Two scalar operands preserve the x7/stack split expected by va_arg.
        carrier.shape = CoercionShape::structure(vec![
            CoercionField::new(ByteOffset::new(0), CoercionShape::Scalar(carrier.element)),
            CoercionField::new(ByteOffset::new(8), CoercionShape::Scalar(carrier.element)),
        ])?;
        banks.general = 8;
        let slot = reserve_stack(banks, 8, carrier.alignment)?;
        vec![aapcs64_x(7)?, TypedAbiLocation::Stack(slot)]
    } else {
        banks.general = 8;
        let slot = reserve_stack(banks, u64::from(carrier.word_count) * 8, carrier.alignment)?;
        vec![TypedAbiLocation::Stack(slot); usize::from(carrier.word_count)]
    };
    let ranges = classifier.payload_ranges(value.ty())?;
    let shape = carrier.shape.clone();
    let pieces = composite_pieces(value, &carrier, &ranges, &locations)?;
    Ok(ParameterTransport::Direct(DirectTransport::new(
        shape, pieces,
    )?))
}

fn composite_carrier(
    classification: &Aapcs64TypeClassification,
) -> Result<CompositeCarrier, AbiError> {
    let layout = classification.value.layout();
    let alignment = if classification.argument_alignment.get() > 8 {
        Alignment::new(16)?
    } else {
        Alignment::new(8)?
    };
    let size = align_up(layout.size(), alignment.get())?;
    let word_count = u8::try_from(size / 8)
        .map_err(|_| invalid("AAPCS64 composite carrier exceeds its word count"))?;
    if classification.pointer_only && alignment.get() == 8 {
        let shape = if word_count == 1 {
            CoercionShape::Scalar(AbiScalar::Pointer)
        } else {
            CoercionShape::array(AbiScalar::Pointer, u32::from(word_count))?
        };
        return Ok(CompositeCarrier {
            shape,
            element: AbiScalar::Pointer,
            word_count,
            alignment,
            split_i128: false,
        });
    }
    if alignment.get() == 16 {
        return Ok(CompositeCarrier {
            shape: CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W128)),
            element: AbiScalar::Integer(IntegerWidth::W64),
            word_count: 2,
            alignment,
            split_i128: true,
        });
    }
    if word_count == 1 {
        Ok(CompositeCarrier {
            shape: CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W64)),
            element: AbiScalar::Integer(IntegerWidth::W64),
            word_count,
            alignment,
            split_i128: false,
        })
    } else {
        Ok(CompositeCarrier {
            shape: CoercionShape::array(
                AbiScalar::Integer(IntegerWidth::W64),
                u32::from(word_count),
            )?,
            element: AbiScalar::Integer(IntegerWidth::W64),
            word_count,
            alignment,
            split_i128: false,
        })
    }
}

fn composite_pieces(
    value: TypedValue,
    carrier: &CompositeCarrier,
    ranges: &[AbiByteRange],
    locations: &[TypedAbiLocation],
) -> Result<Vec<AbiPiece>, AbiError> {
    if locations.len() != usize::from(carrier.word_count) {
        return Err(invalid(
            "AAPCS64 composite register count disagrees with its carrier",
        ));
    }
    let mut pieces = Vec::with_capacity(locations.len());
    for (index, location) in locations.iter().copied().enumerate() {
        let window_offset = u64::try_from(index)
            .ok()
            .and_then(|index| index.checked_mul(8))
            .ok_or_else(|| invalid("AAPCS64 composite carrier offset overflows"))?;
        let fragments = fragments_in_window(ranges, window_offset, 8, value.layout().size())?;
        let (path, part) = if carrier.split_i128 {
            (
                CoercionPath::root(),
                if index == 0 {
                    CoercionPart::Low
                } else {
                    CoercionPart::High
                },
            )
        } else if carrier.word_count == 1 {
            (CoercionPath::root(), CoercionPart::Whole)
        } else {
            (
                CoercionPath::root()
                    .child(u32::try_from(index).map_err(|_| {
                        invalid("AAPCS64 composite carrier index exceeds the plan")
                    })?),
                CoercionPart::Whole,
            )
        };
        let piece = if fragments.is_empty() {
            AbiPiece::zero_filled(carrier.element, location, path, part)?
        } else {
            AbiPiece::new(
                fragments,
                carrier.element,
                Extension::None,
                location,
                path,
                part,
            )?
        };
        pieces.push(piece);
    }
    Ok(pieces)
}

fn scalar_return(
    value: TypedValue,
    scalar: AbiScalar,
    extension: Extension,
) -> Result<DirectTransport, AbiError> {
    if scalar == AbiScalar::Integer(IntegerWidth::W128) {
        return i128_transport(value, aapcs64_x(0)?, aapcs64_x(1)?);
    }
    let location = match scalar.register_class() {
        crate::plan::RegisterClass::GeneralPurpose => aapcs64_x(0)?,
        crate::plan::RegisterClass::FloatingPoint => aapcs64_v(0)?,
    };
    scalar_transport(value, scalar, extension, location)
}

fn scalar_transport(
    value: TypedValue,
    scalar: AbiScalar,
    extension: Extension,
    location: TypedAbiLocation,
) -> Result<DirectTransport, AbiError> {
    let fragment = AbiSourceFragment::new(
        AbiByteRange::within(0, value.layout().size(), value.layout().size())?,
        ByteOffset::new(0),
    );
    let piece = AbiPiece::new(
        vec![fragment],
        scalar,
        extension,
        location,
        CoercionPath::root(),
        CoercionPart::Whole,
    )?;
    DirectTransport::new(CoercionShape::Scalar(scalar), vec![piece])
}

fn hfa_return(value: TypedValue, hfa: Aapcs64Hfa) -> Result<DirectTransport, AbiError> {
    // Transport each member in its own V register, independently of how
    // the backend groups fields in the source aggregate's storage type.
    let shape = CoercionShape::array(hfa.element, hfa.count.get())?;
    let scalar_size = hfa.element.byte_size(8);
    let pieces = (0..hfa.count.get())
        .map(|index| {
            let offset = u64::from(index)
                .checked_mul(scalar_size)
                .ok_or_else(|| invalid("AAPCS64 HFA return offset overflows"))?;
            let piece =
                AbiPiece::new(
                    vec![AbiSourceFragment::new(
                        AbiByteRange::within(offset, scalar_size, value.layout().size())?,
                        ByteOffset::new(0),
                    )],
                    hfa.element,
                    Extension::None,
                    aapcs64_v(u8::try_from(index).map_err(|_| {
                        invalid("AAPCS64 HFA result register index exceeds the plan")
                    })?)?,
                    CoercionPath::root().child(index),
                    CoercionPart::Whole,
                )?;
            Ok(piece)
        })
        .collect::<Result<Vec<_>, AbiError>>()?;
    DirectTransport::new(shape, pieces)
}

fn composite_return(
    classifier: &mut AbiClassifier<'_>,
    classification: &Aapcs64TypeClassification,
) -> Result<DirectTransport, AbiError> {
    let value = classification.value;
    let size = value.layout().size();
    let ranges = classifier.payload_ranges(value.ty())?;
    if size <= 8 {
        let bits = size
            .checked_mul(8)
            .and_then(|bits| u16::try_from(bits).ok())
            .and_then(IntegerWidth::from_bits)
            .ok_or_else(|| invalid("AAPCS64 direct result width is unsupported"))?;
        let scalar = AbiScalar::Integer(bits);
        let fragments = fragments_in_window(&ranges, 0, scalar.byte_size(8), size)?;
        let piece = if fragments.is_empty() {
            AbiPiece::zero_filled(
                scalar,
                aapcs64_x(0)?,
                CoercionPath::root(),
                CoercionPart::Whole,
            )?
        } else {
            AbiPiece::new(
                fragments,
                scalar,
                Extension::None,
                aapcs64_x(0)?,
                CoercionPath::root(),
                CoercionPart::Whole,
            )?
        };
        return DirectTransport::new(CoercionShape::Scalar(scalar), vec![piece]);
    }

    let split_i128 = value.layout().alignment().get() >= 16;
    let shape = if split_i128 {
        CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W128))
    } else {
        CoercionShape::array(AbiScalar::Integer(IntegerWidth::W64), 2)?
    };
    let carrier = AbiScalar::Integer(IntegerWidth::W64);
    let pieces = (0..2_u32)
        .map(|index| {
            let window_offset = u64::from(index) * 8;
            let location = aapcs64_x(
                u8::try_from(index)
                    .map_err(|_| invalid("AAPCS64 result word exceeds its register bank"))?,
            )?;
            let path = if split_i128 {
                CoercionPath::root()
            } else {
                CoercionPath::root().child(index)
            };
            let part = if split_i128 {
                if index == 0 {
                    CoercionPart::Low
                } else {
                    CoercionPart::High
                }
            } else {
                CoercionPart::Whole
            };
            let fragments = fragments_in_window(&ranges, window_offset, 8, value.layout().size())?;
            if fragments.is_empty() {
                AbiPiece::zero_filled(carrier, location, path, part)
            } else {
                AbiPiece::new(fragments, carrier, Extension::None, location, path, part)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    DirectTransport::new(shape, pieces)
}

fn fragments_in_window(
    ranges: &[AbiByteRange],
    start: u64,
    size: u64,
    storage_size: u64,
) -> Result<Vec<AbiSourceFragment>, AbiError> {
    let end = start
        .checked_add(size)
        .ok_or_else(|| invalid("AAPCS64 carrier window overflows"))?;
    ranges
        .iter()
        .filter_map(|range| {
            let source_start = range.offset().get().max(start);
            let source_end = range.end().min(end);
            (source_start < source_end).then_some((source_start, source_end))
        })
        .map(|(source_start, source_end)| {
            Ok(AbiSourceFragment::new(
                AbiByteRange::within(source_start, source_end - source_start, storage_size)?,
                ByteOffset::new(source_start - start),
            ))
        })
        .collect()
}

fn assign_general_pointer(banks: &mut RegisterBanks) -> Result<TypedAbiLocation, AbiError> {
    if banks.general < 8 {
        let location = aapcs64_x(banks.general)?;
        banks.general += 1;
        return Ok(location);
    }
    banks.general = 8;
    let slot = reserve_stack(banks, 8, Alignment::new(8)?)?;
    Ok(TypedAbiLocation::Stack(slot))
}

fn reserve_stack(
    banks: &mut RegisterBanks,
    size: u64,
    alignment: Alignment,
) -> Result<TypedStackSlot, AbiError> {
    let offset = align_up(banks.stack, alignment.get())?;
    banks.stack = offset
        .checked_add(size)
        .ok_or_else(|| invalid("AAPCS64 stack area overflows"))?;
    TypedStackSlot::new(offset, size, alignment.get())
}

fn aapcs64_hfa_alignment(natural: Alignment) -> Result<Alignment, AbiError> {
    Alignment::new(if natural.get() >= 16 { 16 } else { 8 })
}

fn align_general_to_even(index: u8) -> Result<u8, AbiError> {
    index
        .checked_add(index & 1)
        .ok_or_else(|| invalid("AAPCS64 general-register alignment overflows"))
}

fn aapcs64_x(index: u8) -> Result<TypedAbiLocation, AbiError> {
    Ok(TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(
        Aarch64X::new(index)?,
    )))
}

fn aapcs64_v(index: u8) -> Result<TypedAbiLocation, AbiError> {
    Ok(TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(
        Aarch64V::new(index)?,
    )))
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::test_fixtures::{AggregateFieldInput, AggregateFieldTestSetup};
    use jai_semantic_model::{
        AggregateKey, AggregateKind, AggregateMemberLayout, PrimitiveType, Target, TargetSpec,
        Type, TypeInterner,
    };

    use super::*;
    use crate::plan::AbiOperandRole;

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

    fn set_no_padding(
        types: &TypeInterner,
        aggregates: &mut jai_semantic_model::AggregateStore,
        ty: TypeId,
    ) {
        let record = types.get_shared(ty).unwrap();
        let Type::Aggregate { definition, .. } = record.as_ref() else {
            unreachable!();
        };
        aggregates.get_mut(*definition).unwrap().no_padding = true;
    }

    fn set_member_alignment(
        types: &TypeInterner,
        aggregates: &mut jai_semantic_model::AggregateStore,
        ty: TypeId,
        name: &str,
        alignment: u64,
    ) {
        let record = types.get_shared(ty).unwrap();
        let Type::Aggregate { definition, .. } = record.as_ref() else {
            unreachable!();
        };
        aggregates
            .get_mut(*definition)
            .unwrap()
            .update_test_field(name, |field| {
                field.layout = AggregateMemberLayout {
                    alignment: Some(alignment),
                    placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                }
            });
    }

    fn aapcs64_classifier<'a>(
        types: &'a TypeInterner,
        aggregates: &'a jai_semantic_model::AggregateStore,
    ) -> AbiClassifier<'a> {
        AbiClassifier::new(types, aggregates, TargetSpec::of(Target::LinuxArm64))
    }

    fn plan(
        classifier: &mut AbiClassifier<'_>,
        signature: &AbiSignature<'_>,
    ) -> crate::plan::CanonicalAbiPlan {
        super::plan(classifier, signature).unwrap()
    }

    fn direct(parameter: &TypedParameter) -> &DirectTransport {
        let ParameterTransport::Direct(direct) = parameter.transport() else {
            panic!("AAPCS64 parameter should be directly transported");
        };
        direct
    }

    fn x(index: u8) -> TypedAbiLocation {
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(Aarch64X::new(index).unwrap()))
    }

    fn v(index: u8) -> TypedAbiLocation {
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(Aarch64V::new(index).unwrap()))
    }

    fn stack(offset: u64, size: u64, alignment: u64) -> TypedAbiLocation {
        TypedAbiLocation::Stack(TypedStackSlot::new(offset, size, alignment).unwrap())
    }

    #[test]
    fn windows_arm64_variadic_inputs_share_integer_slots_but_results_keep_their_banks() {
        use PrimitiveType::{F32, F64, S128, U64};
        let (mut types, aggregates) = crate::test_support::classifier();
        let [float, double, word, wide] =
            [F32, F64, U64, S128].map(|ty| types.intern(Type::Primitive(ty)));
        let [pair, triple, large] = [(double, 2), (double, 3), (word, 3)]
            .map(|(element, length)| types.intern(Type::FixedArray { element, length }));
        let mut classifier =
            AbiClassifier::new(&types, &aggregates, TargetSpec::of(Target::WindowsArm64));
        let fixed = [float, pair, triple];
        let empty = plan(
            &mut classifier,
            &AbiSignature::c_variadic(&fixed, &[], &[triple], CResultPolicy::Default).unwrap(),
        );
        let args = empty.parameters();
        assert_eq!(direct(&args[0]).pieces()[0].carrier(), AbiScalar::Float32);
        assert_eq!(direct(&args[0]).pieces()[0].location(), x(0));
        assert_eq!(direct(&args[1]).pieces()[1].location(), x(2));
        assert!(
            matches!(args[2].transport(), ParameterTransport::Indirect(copy) if copy.pointer() == x(3))
        );
        assert!(
            matches!(empty.return_transport(), ReturnTransport::Direct(result) if result.pieces()[2].location() == v(2))
        );

        let parameters = [word, word, word, word, word, word, word, pair, float];
        for boundary in [7, 8] {
            let (fixed, tail) = parameters.split_at(boundary);
            let split = plan(
                &mut classifier,
                &AbiSignature::c_variadic(fixed, tail, &[large], CResultPolicy::Default).unwrap(),
            );
            assert!(
                matches!(split.return_transport(), ReturnTransport::Indirect(result) if result.pointer() == x(8))
            );
            let args = split.parameters();
            assert_eq!(direct(&args[7]).pieces()[0].location(), x(7));
            assert_eq!(direct(&args[7]).pieces()[1].location(), stack(0, 8, 8));
            assert_eq!(direct(&args[8]).pieces()[0].location(), stack(8, 8, 8));
            assert_eq!(direct(&args[8]).pieces()[0].carrier(), AbiScalar::Float64);
            assert_eq!(split.stack_size(), 16);
        }
        let ordinary = plan(
            &mut classifier,
            &AbiSignature::c(&parameters, &[], CResultPolicy::Default).unwrap(),
        );
        assert_eq!(
            direct(&ordinary.parameters()[7]).pieces()[0].location(),
            v(0)
        );
        assert_eq!(
            direct(&ordinary.parameters()[8]).pieces()[0].location(),
            v(2)
        );
        let aligned = plan(
            &mut classifier,
            &AbiSignature::c_variadic(&[word], &[wide, float], &[], CResultPolicy::Default)
                .unwrap(),
        );
        assert_eq!(
            direct(&aligned.parameters()[1]).pieces()[0].location(),
            x(2)
        );
        assert_eq!(
            direct(&aligned.parameters()[2]).pieces()[0].location(),
            x(4)
        );
    }

    #[test]
    fn darwin_arm64_uses_odd_pairs_and_packs_fixed_spills_for_c_and_jai() {
        use PrimitiveType::{S8, S128, U16};
        let (mut types, aggregates) = crate::test_support::classifier();
        let [byte, short, wide] = [S8, U16, S128].map(|ty| types.intern(Type::Primitive(ty)));
        let fixed = [byte, wide, byte, byte, byte, byte, byte, byte, short];
        let mut classifier =
            AbiClassifier::new(&types, &aggregates, TargetSpec::of(Target::MacosArm64));
        let c = classifier
            .plan(&AbiSignature::c(&fixed, &[byte], CResultPolicy::Default).unwrap())
            .unwrap();
        let jai = classifier
            .plan(&AbiSignature::jai(&fixed, &[], false))
            .unwrap();
        for plan in [&c, &jai] {
            let args = plan.canonical().parameters();
            assert_eq!(direct(&args[1]).pieces()[0].location(), x(1));
            assert_eq!(direct(&args[1]).pieces()[1].location(), x(2));
            assert_eq!(direct(&args[6]).pieces()[0].location(), x(7));
            assert_eq!(direct(&args[7]).pieces()[0].location(), stack(0, 1, 1));
            assert_eq!(direct(&args[8]).pieces()[0].location(), stack(2, 2, 2));
        }
        let args = c.canonical().parameters();
        assert_eq!(direct(&args[0]).pieces()[0].extension(), Extension::Sign);
        assert_eq!(direct(&args[8]).pieces()[0].extension(), Extension::Zero);
        assert!(
            matches!(c.canonical().return_transport(), ReturnTransport::Direct(result) if result.pieces()[0].extension() == Extension::Sign)
        );
    }

    #[test]
    fn darwin_arm64_fixed_hfas_pack_but_anonymous_arguments_take_whole_stack_slots() {
        use PrimitiveType::{F32, U8, U64};
        let (mut types, aggregates) = crate::test_support::classifier();
        let [float, byte, word] = [F32, U8, U64].map(|ty| types.intern(Type::Primitive(ty)));
        let hfa = types.intern(Type::FixedArray {
            element: float,
            length: 3,
        });
        let large = types.intern(Type::FixedArray {
            element: word,
            length: 3,
        });
        let mut classifier =
            AbiClassifier::new(&types, &aggregates, TargetSpec::of(Target::MacosArm64));
        let mut fixed = vec![float; 9];
        fixed.extend([hfa, float]);
        let spilled = classifier
            .plan(&AbiSignature::c_variadic(&fixed, &[byte], &[], CResultPolicy::Default).unwrap())
            .unwrap();
        let args = spilled.canonical().parameters();
        assert_eq!(direct(&args[9]).aapcs64_hfa_alignment(), None);
        assert_eq!(direct(&args[9]).pieces()[0].location(), stack(4, 12, 4));
        assert_eq!(direct(&args[10]).pieces()[0].location(), stack(16, 4, 4));
        assert_eq!(direct(&args[11]).pieces()[0].location(), stack(24, 8, 8));

        let tail = [float, byte, hfa, large];
        let variadic = classifier
            .plan(
                &AbiSignature::c_variadic(&[word], &tail, &[large], CResultPolicy::Default)
                    .unwrap(),
            )
            .unwrap();
        let plan = variadic.canonical();
        let args = plan.parameters();
        assert!(
            matches!(plan.return_transport(), ReturnTransport::Indirect(sret) if sret.pointer() == x(8))
        );
        assert_eq!(direct(&args[0]).pieces()[0].location(), x(0));
        assert_eq!(direct(&args[1]).pieces()[0].carrier(), AbiScalar::Float64);
        assert_eq!(direct(&args[1]).pieces()[0].location(), stack(0, 8, 8));
        assert_eq!(
            direct(&args[2]).pieces()[0].carrier(),
            AbiScalar::Integer(IntegerWidth::W32)
        );
        assert_eq!(direct(&args[2]).pieces()[0].location(), stack(8, 8, 8));
        assert!(
            direct(&args[3])
                .pieces()
                .iter()
                .all(|p| p.location() == stack(16, 16, 8))
        );
        assert!(
            matches!(args[4].transport(), ParameterTransport::Indirect(copy) if copy.pointer() == stack(32, 8, 8))
        );
        assert_eq!(plan.stack_size(), 48);
    }

    #[test]
    fn aapcs64_uses_independent_register_banks_and_even_i128_pairs() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
        let s8_ty = types.intern(Type::Primitive(PrimitiveType::S8));
        let s16_ty = types.intern(Type::Primitive(PrimitiveType::S16));
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let s128_ty = types.intern(Type::Primitive(PrimitiveType::S128));
        let fixed = [bool_ty, s8_ty, s16_ty, f32_ty, s128_ty];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[s128_ty], CResultPolicy::Default).unwrap(),
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[0].carrier(),
            AbiScalar::Integer(IntegerWidth::W1)
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[0].extension(),
            Extension::None
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[0].location(),
            x(0)
        );
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].extension(),
            Extension::None
        );
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].location(),
            x(1)
        );
        assert_eq!(
            direct(&planned.parameters()[2]).pieces()[0].location(),
            x(2)
        );
        assert_eq!(
            direct(&planned.parameters()[3]).pieces()[0].location(),
            v(0)
        );
        let wide = direct(&planned.parameters()[4]).pieces();
        assert_eq!(wide[0].part(), CoercionPart::Low);
        assert_eq!(wide[1].part(), CoercionPart::High);
        assert_eq!(wide[0].location(), x(4));
        assert_eq!(wide[1].location(), x(5));
        let ReturnTransport::Direct(result) = planned.return_transport() else {
            panic!("AAPCS64 i128 result is returned directly");
        };
        assert_eq!(result.pieces()[0].location(), x(0));
        assert_eq!(result.pieces()[1].location(), x(1));

        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let exhausted = [u64_ty; 7]
            .into_iter()
            .chain([s128_ty, u64_ty])
            .collect::<Vec<_>>();
        let mut classifier = aapcs64_classifier(&types, &aggregates);
        let plan = plan(
            &mut classifier,
            &AbiSignature::c(&exhausted, &[], CResultPolicy::Default).unwrap(),
        );
        let ParameterTransport::Direct(wide) = plan.parameters()[7].transport() else {
            panic!("register-exhausted i128 keeps one grouped value");
        };
        assert!(wide.pieces().iter().all(|piece| matches!(
            piece.location(),
            TypedAbiLocation::Stack(slot) if slot.offset().get() == 0
                && slot.size().get() == 16 && slot.alignment().get() == 16
        )));
        assert!(matches!(
            plan.parameters()[8].transport(),
            ParameterTransport::Direct(direct)
                if direct.pieces()[0].location() == TypedAbiLocation::Stack(
                    TypedStackSlot::new(16, 8, 8).unwrap()
                )
        ));
        assert_eq!(plan.stack_size(), 32);
    }

    #[test]
    fn aapcs64_hfa_exhaustion_spills_the_group_and_closes_the_fp_bank() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let hfa = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsHfaFour",
            AggregateKind::Struct,
            5001,
            vec![
                member("a", f32_ty),
                member("b", f32_ty),
                member("c", f32_ty),
                member("d", f32_ty),
            ],
        );
        let fixed = [f32_ty; 7]
            .into_iter()
            .chain([hfa, f32_ty])
            .collect::<Vec<_>>();
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        );
        let hfa_direct = direct(&planned.parameters()[7]);
        assert_eq!(
            hfa_direct.shape(),
            &CoercionShape::array(AbiScalar::Float32, 4).unwrap()
        );
        assert_eq!(
            hfa_direct.aapcs64_hfa_alignment(),
            Some(Alignment::new(8).unwrap())
        );
        assert!(hfa_direct.pieces().iter().all(|piece| matches!(
            piece.location(),
            TypedAbiLocation::Stack(slot)
                if slot.offset().get() == 0 && slot.size().get() == 16
                    && slot.alignment().get() == 8
        )));
        assert_eq!(
            direct(&planned.parameters()[8]).pieces()[0].location(),
            TypedAbiLocation::Stack(TypedStackSlot::new(16, 8, 8).unwrap())
        );
        assert_eq!(planned.stack_size(), 32);
    }

    #[test]
    fn aapcs64_overaligned_hfa_spill_retains_sixteen_byte_alignment() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let hfa = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsOverAlignedHfa",
            AggregateKind::Struct,
            5012,
            vec![
                member("a", f32_ty),
                member("b", f32_ty),
                member("c", f32_ty),
                member("d", f32_ty),
            ],
        );
        set_member_alignment(&types, &mut aggregates, hfa, "a", 16);
        let fixed = [f32_ty; 5]
            .into_iter()
            .chain([hfa, f32_ty])
            .collect::<Vec<_>>();
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        );

        let grouped = direct(&planned.parameters()[5]);
        assert_eq!(
            grouped.shape(),
            &CoercionShape::array(AbiScalar::Float32, 4).unwrap()
        );
        assert_eq!(
            grouped.aapcs64_hfa_alignment(),
            Some(Alignment::new(16).unwrap())
        );
        assert!(grouped.pieces().iter().all(|piece| matches!(
            piece.location(),
            TypedAbiLocation::Stack(slot)
                if slot.offset().get() == 0 && slot.size().get() == 16
                    && slot.alignment().get() == 16
        )));
        assert_eq!(
            direct(&planned.parameters()[6]).pieces()[0].location(),
            TypedAbiLocation::Stack(TypedStackSlot::new(16, 8, 8).unwrap())
        );
        assert_eq!(planned.stack_size(), 32);
    }

    #[test]
    fn aapcs64_flattens_packed_hfas_and_union_alternatives() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let packed = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsPackedHfa",
            AggregateKind::Struct,
            5002,
            vec![member("first", f32_ty), member("second", f32_ty)],
        );
        set_no_padding(&types, &mut aggregates, packed);
        let pair = types.intern(Type::FixedArray {
            element: f32_ty,
            length: 2,
        });
        let union = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsHfaUnion",
            AggregateKind::Union,
            5003,
            vec![member("one", f32_ty), member("two", pair)],
        );
        let fixed = [packed, union];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[0].location(),
            v(0)
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[1].location(),
            v(1)
        );
        assert_eq!(
            direct(&planned.parameters()[0]).aapcs64_hfa_alignment(),
            Some(Alignment::new(8).unwrap())
        );
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].location(),
            v(2)
        );
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[1].location(),
            v(3)
        );
    }

    #[test]
    fn aapcs64_uses_pointer_carriers_and_zeroes_composite_padding() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let packed = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsPackedMixed",
            AggregateKind::Struct,
            5004,
            vec![member("tag", u8_ty), member("payload", f64_ty)],
        );
        set_no_padding(&types, &mut aggregates, packed);
        let pair = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsIntegerPair",
            AggregateKind::Struct,
            5005,
            vec![member("first", u64_ty), member("last", u32_ty)],
        );
        let pointer = types.intern(Type::Pointer {
            pointee: u64_ty,
            typed: true,
        });
        let pointers = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsPointerPair",
            AggregateKind::Struct,
            5006,
            vec![member("first", pointer), member("second", pointer)],
        );
        let aligned = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsAlignedScalar",
            AggregateKind::Struct,
            5007,
            vec![member("value", u64_ty)],
        );
        set_member_alignment(&types, &mut aggregates, aligned, "value", 16);
        let fixed = [packed, pair, pointers, aligned];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        );
        let mixed = direct(&planned.parameters()[0]);
        assert_eq!(
            mixed.shape(),
            &CoercionShape::array(AbiScalar::Integer(IntegerWidth::W64), 2).unwrap()
        );
        assert_eq!(mixed.pieces()[0].location(), x(0));
        assert_eq!(mixed.pieces()[1].location(), x(1));
        assert_eq!(
            mixed.pieces()[1].source_fragments()[0]
                .source()
                .size()
                .get(),
            1
        );

        let pointer_pair = direct(&planned.parameters()[2]);
        assert_eq!(
            pointer_pair.shape(),
            &CoercionShape::array(AbiScalar::Pointer, 2).unwrap()
        );

        let aligned_scalar = direct(&planned.parameters()[3]);
        assert_eq!(
            aligned_scalar.shape(),
            &CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W128))
        );
        assert_eq!(aligned_scalar.pieces()[0].location(), x(6));
        assert_eq!(aligned_scalar.pieces()[1].location(), x(7));
        assert!(aligned_scalar.pieces()[1].is_zero_filled());
    }

    #[test]
    fn aapcs64_any_and_descriptors_use_their_physical_field_layouts() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let any_ty = types.intern(Type::Primitive(PrimitiveType::Any));
        let string_ty = types.intern(Type::Primitive(PrimitiveType::String));
        let view_ty = types.intern(Type::ArrayView { element: u64_ty });
        let resizable_ty = types.intern(Type::ResizableArray { element: u64_ty });
        let fixed = [any_ty, string_ty, view_ty, resizable_ty];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        );

        assert_eq!(
            direct(&planned.parameters()[0]).shape(),
            &CoercionShape::array(AbiScalar::Pointer, 2).unwrap()
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[0].carrier(),
            AbiScalar::Pointer
        );
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[1].carrier(),
            AbiScalar::Pointer
        );
        for parameter in &planned.parameters()[1..3] {
            assert_eq!(
                direct(parameter).shape(),
                &CoercionShape::array(AbiScalar::Integer(IntegerWidth::W64), 2).unwrap()
            );
        }
        assert!(matches!(
            planned.parameters()[3].transport(),
            ParameterTransport::Indirect(indirect)
                if indirect.purpose() == IndirectPurpose::CCallerCopy
        ));
    }

    #[test]
    fn aapcs64_large_composites_and_forced_sret_use_copy_pointer_and_x8() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let large = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsLarge",
            AggregateKind::Struct,
            5008,
            vec![
                member("first", u64_ty),
                member("second", u64_ty),
                member("third", u64_ty),
            ],
        );
        let fixed = [large, u64_ty];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[large], CResultPolicy::Default).unwrap(),
        );
        assert!(matches!(
            planned.return_transport(),
            ReturnTransport::Indirect(result)
                if result.pointer() == x(8)
                    && result.pointer_echo() == ReturnPointerEcho::Void
        ));
        assert!(matches!(
            planned.parameters()[0].transport(),
            ParameterTransport::Indirect(indirect)
                if indirect.purpose() == IndirectPurpose::CCallerCopy
                    && indirect.pointer() == x(0)
                    && indirect.temporary_alignment() == Some(Alignment::new(8).unwrap())
        ));
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].location(),
            x(1)
        );
        assert_eq!(planned.operands().collect::<Vec<_>>(), vec![
            AbiOperandRole::HiddenSret,
            AbiOperandRole::Parameter(0),
            AbiOperandRole::Parameter(1)
        ]);

        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let mut classifier = aapcs64_classifier(&types, &aggregates);
        let forced = plan(
            &mut classifier,
            &AbiSignature::c(&[u64_ty], &[f32_ty], CResultPolicy::ForceSret).unwrap(),
        );
        assert!(matches!(
            forced.return_transport(),
            ReturnTransport::Indirect(result) if result.pointer() == x(8)
        ));
        assert_eq!(direct(&forced.parameters()[0]).pieces()[0].location(), x(0));
    }

    #[test]
    fn aapcs64_variadic_actuals_share_native_assignment_without_x64_metadata() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
        let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
        let hfa = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsVariadicHfa",
            AggregateKind::Struct,
            5009,
            vec![member("first", f32_ty), member("second", f32_ty)],
        );
        let fixed = [s32_ty];
        let tail = [f32_ty, u8_ty, hfa];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c_variadic(&fixed, &tail, &[], CResultPolicy::Default).unwrap(),
        );
        let VariadicTransport::NativeTail(native) = planned.variadic() else {
            panic!("AAPCS64 C variadic calls retain native tail metadata");
        };
        assert_eq!(native.fixed_parameter_count().get(), 1);
        assert_eq!(native.vector_register_count().get(), 0);
        assert!(native.win64_float_mirrors().is_empty());
        assert_eq!(
            native.promotions()[0].conversion(),
            crate::CDefaultConversion::F32ToF64
        );
        assert_eq!(
            native.promotions()[1].conversion(),
            crate::CDefaultConversion::IntegerToS32 {
                source_bits: 8,
                signed: false,
            }
        );
        assert_eq!(planned.parameters().len(), 4);
        assert_eq!(
            direct(&planned.parameters()[0]).pieces()[0].location(),
            x(0)
        );
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].carrier(),
            AbiScalar::Float64
        );
        assert_eq!(
            direct(&planned.parameters()[1]).pieces()[0].location(),
            v(0)
        );
        assert_eq!(
            direct(&planned.parameters()[2]).pieces()[0].location(),
            x(1)
        );
        assert_eq!(
            direct(&planned.parameters()[3]).pieces()[0].location(),
            v(1)
        );
        assert_eq!(
            direct(&planned.parameters()[3]).pieces()[1].location(),
            v(2)
        );
    }

    #[test]
    fn aapcs64_small_composite_returns_use_the_exact_storage_integer_width() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
        let u16_ty = types.intern(Type::Primitive(PrimitiveType::U16));
        let small = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsThreeByteResult",
            AggregateKind::Struct,
            5010,
            vec![member("tag", u8_ty), member("payload", u16_ty)],
        );
        set_no_padding(&types, &mut aggregates, small);
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&[], &[small], CResultPolicy::Default).unwrap(),
        );
        assert!(matches!(
            planned.return_transport(),
            ReturnTransport::Direct(direct)
                if direct.shape()
                    == &CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W24))
                    && direct.pieces()[0].location() == x(0)
                    && direct.pieces()[0].source_fragments()[0].source().size().get() == 3
        ));
    }

    #[test]
    fn aapcs64_hfa_result_uses_the_start_of_the_vector_result_bank() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let hfa = types.intern(Type::FixedArray {
            element: f64_ty,
            length: 3,
        });
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&[], &[hfa], CResultPolicy::Default).unwrap(),
        );
        let ReturnTransport::Direct(result) = planned.return_transport() else {
            panic!("AAPCS64 HFA result is direct");
        };
        assert_eq!(
            result.shape(),
            &CoercionShape::array(AbiScalar::Float64, 3).unwrap()
        );
        assert_eq!(result.pieces()[0].location(), v(0));
        assert_eq!(result.pieces()[1].location(), v(1));
        assert_eq!(result.pieces()[2].location(), v(2));
    }

    #[test]
    fn aapcs64_owner_planner_rejects_flat_variadic_actuals() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let fixed = [s32_ty, s32_ty];
        let mut classifier = aapcs64_classifier(&types, &aggregates);
        assert!(
            super::plan(
                &mut classifier,
                &AbiSignature::new(&fixed, &[], CallingConvention::C, false).variadic(true)
            )
            .is_err()
        );
    }

    #[test]
    fn aapcs64_ignores_zero_sized_composites_without_shifting_later_formals() {
        let (mut types, mut aggregates) = crate::test_support::classifier();
        let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
        let empty = aggregate(
            &mut types,
            &mut aggregates,
            "AapcsEmpty",
            AggregateKind::Struct,
            5011,
            Vec::new(),
        );
        let empty_array = types.intern(Type::FixedArray {
            element: u32_ty,
            length: 0,
        });
        let fixed = [empty, empty_array, u32_ty];
        let mut classifier = aapcs64_classifier(&types, &aggregates);

        let planned = plan(
            &mut classifier,
            &AbiSignature::c(&fixed, &[], CResultPolicy::Default).unwrap(),
        );

        assert!(matches!(
            planned.parameters()[0].transport(),
            ParameterTransport::Ignore
        ));
        assert!(matches!(
            planned.parameters()[1].transport(),
            ParameterTransport::Ignore
        ));
        assert_eq!(
            direct(&planned.parameters()[2]).pieces()[0].location(),
            x(0)
        );
    }
}
