use jai_semantic_model::{TargetAbi, TypeId};

use super::AbiSignature;
use crate::AbiError;
use crate::classify::{AbiClassifier, DenseLanes, StorageRepresentation, ValueUse};
use crate::plan::canonical::{CanonicalAbiPlan, JaiResults, TypedParameter, TypedValue, ValueKind};
use crate::plan::{
    Aarch64V, AbiByteRange, AbiOutputSlot, AbiPiece, AbiScalar, AbiSourceFragment, Alignment,
    ByteOffset, CoercionPart, CoercionPath, CoercionShape, DirectTransport, IndirectPurpose,
    IndirectTransport, IntegerWidth, ParameterIndex, ParameterTransport, RegisterClass, SysVGpr,
    SysVXmm, TypedAbiLocation, TypedStackSlot, ValueLayout, WIN64_ARGUMENT_POSITIONS,
    WIN64_SHADOW_BYTES, WIN64_SLOT_BYTES, align_up,
};

fn invalid(message: &'static str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Copy)]
pub(super) enum Boundary {
    Callable,
    DirectOnly,
}

// Jai retains its context-first, scalar-by-value, aggregate-pointer,
// trailing-output-slot convention on AAPCS64 and wasm64. AAPCS64 uses its
// separate integer/floating argument banks; wasm64 uses consecutive parameters
// and the target's 64-bit pointer representation.
pub(super) fn plan(
    classifier: &mut AbiClassifier<'_>,
    signature: &AbiSignature<'_>,
    boundary: Boundary,
) -> Result<crate::plan::AbiPlan, AbiError> {
    if signature.is_variadic() || signature.forces_sret() {
        return Err(invalid(
            "Jai requires completed pack formals and no C sret override",
        ));
    }
    let abi = classifier.target.abi();
    let pointer_layout = pointer_layout()?;
    let mut registers = Registers::default();
    let mut stack = if abi == TargetAbi::Win64 {
        u64::from(WIN64_SHADOW_BYTES)
    } else {
        0
    };
    let context = signature
        .has_context()
        .then(|| {
            assign_location(
                abi,
                RegisterClass::GeneralPurpose,
                &mut registers,
                &mut stack,
                pointer_layout,
            )
        })
        .transpose()?;

    let mut parameters = Vec::with_capacity(signature.fixed_parameters().len());
    for &ty in signature.fixed_parameters() {
        parameters.push(assign_parameter(
            classifier,
            boundary,
            ty,
            abi,
            &mut registers,
            &mut stack,
        )?);
    }

    let results = assign_results(
        classifier,
        boundary,
        signature.returns(),
        &mut registers,
        &mut stack,
    )?;
    let stack_size = if abi == TargetAbi::Wasm {
        0
    } else {
        u32::try_from(align_up(stack, 16)?)
            .map_err(|_| invalid("Jai stack area exceeds the plan range"))?
    };
    let typed =
        CanonicalAbiPlan::new_jai(classifier.target, context, parameters, results, stack_size)?;
    Ok(crate::plan::AbiPlan::new_typed(typed))
}

/// Decide before reserving locations: an unused output argument can extend
/// the outgoing stack frame even in a leaf call. Keep siblings together.
fn assign_results(
    classifier: &mut AbiClassifier<'_>,
    boundary: Boundary,
    types: &[TypeId],
    registers: &mut Registers,
    stack: &mut u64,
) -> Result<JaiResults, AbiError> {
    let abi = classifier.target.abi();
    let mut returns = Vec::with_capacity(types.len());
    // Start with register bool width; only the slot path needs byte storage.
    let mut count = 0;
    let mut scalars = true;
    let mut aggregate = None;
    for &ty in types {
        let (value, repr, layout) = classifier.jai_value(ty, ValueUse::DirectResult)?;
        returns.push(value);
        if value.kind != ValueKind::Marker {
            count += 1;
            scalars &= value.register_scalar().is_some();
            if count == 1 && matches!(repr, StorageRepresentation::Aggregate) {
                aggregate = Some(layout);
            }
        }
    }
    if matches!(boundary, Boundary::DirectOnly) {
        if scalars && (count == 1 || (count == 2 && abi != TargetAbi::Wasm)) {
            return Ok(JaiResults::Registers {
                returns,
                snapshot: None,
            });
        }
        if count == 1
            && let Some(layout) = aggregate
            && let Some(lanes) = classifier.dense_lanes(layout)?
            && (abi != TargetAbi::Wasm || matches!(lanes, DenseLanes::One(_)))
        {
            return Ok(JaiResults::Registers {
                returns,
                snapshot: Some(lanes),
            });
        }
    }
    let mut slots = Vec::with_capacity(count);
    for value in &mut returns {
        if value.kind == ValueKind::Marker {
            continue;
        }
        *value = value.in_storage();
        let pointer = assign_location(
            abi,
            RegisterClass::GeneralPurpose,
            registers,
            stack,
            pointer_layout()?,
        )?;
        slots.push(AbiOutputSlot::new(value.ty(), value.layout(), pointer)?);
    }
    Ok(JaiResults::Slots { returns, slots })
}

fn assign_parameter(
    classifier: &mut AbiClassifier<'_>,
    boundary: Boundary,
    ty: TypeId,
    abi: TargetAbi,
    registers: &mut Registers,
    stack: &mut u64,
) -> Result<TypedParameter, AbiError> {
    let (value, representation, layout) = classifier.jai_value(ty, ValueUse::JaiStorage)?;
    let purpose = match representation {
        // An addressable void formal is still a semantic operand, but has
        // neither payload nor a register, stack or descriptor argument.
        StorageRepresentation::Marker => {
            return Ok(TypedParameter {
                value,
                transport: ParameterTransport::Ignore,
            });
        },
        StorageRepresentation::Scalar(scalar) => {
            return Ok(TypedParameter {
                value,
                transport: ParameterTransport::Direct(assign_scalar(
                    value, scalar, abi, registers, stack,
                )?),
            });
        },
        StorageRepresentation::Aggregate => {
            if matches!(boundary, Boundary::DirectOnly)
                && let Some(lanes) = classifier.dense_lanes(layout)?
                && let Some(direct) = assign_snapshot(lanes, value.layout, abi, registers)?
            {
                return Ok(TypedParameter {
                    value,
                    transport: ParameterTransport::Direct(direct),
                });
            }
            IndirectPurpose::Snapshot
        },
        StorageRepresentation::ResizableArray => IndirectPurpose::DescriptorAlias,
    };
    let pointer = assign_location(
        abi,
        RegisterClass::GeneralPurpose,
        registers,
        stack,
        pointer_layout()?,
    )?;
    let temporary_alignment = purpose
        .requires_copy()
        .then(|| Alignment::new(value.layout.alignment().get()))
        .transpose()?;
    let transport = ParameterTransport::Indirect(IndirectTransport::new(
        ty,
        value.layout,
        pointer,
        purpose,
        temporary_alignment,
    )?);
    Ok(TypedParameter { value, transport })
}

/// All lanes must fit. On failure retain the single snapshot pointer, not a
/// mixture of register and stack pieces (or a SysV stack-byval aggregate).
fn assign_snapshot(
    lanes: DenseLanes,
    layout: ValueLayout,
    abi: TargetAbi,
    registers: &mut Registers,
) -> Result<Option<DirectTransport>, AbiError> {
    let mut trial = registers.clone();
    let mut reserve = |scalar: AbiScalar| trial.reserve(abi, scalar.register_class());
    let direct = match lanes {
        DenseLanes::One(first) => {
            let Some(a) = reserve(first)? else {
                return Ok(None);
            };
            lanes.transport(layout, &[a])?
        },
        DenseLanes::Two([first, second]) => {
            let Some(a) = reserve(first)? else {
                return Ok(None);
            };
            let Some(b) = reserve(second)? else {
                return Ok(None);
            };
            lanes.transport(layout, &[a, b])?
        },
    };
    *registers = trial;
    Ok(Some(direct))
}

fn assign_scalar(
    value: TypedValue,
    scalar: AbiScalar,
    abi: TargetAbi,
    registers: &mut Registers,
    stack: &mut u64,
) -> Result<DirectTransport, AbiError> {
    let parts = scalar_parts(scalar, value.layout)?;
    let class = scalar.register_class();
    let locations = match (abi, scalar) {
        (
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
            AbiScalar::Integer(IntegerWidth::W128),
        ) => {
            if abi != TargetAbi::DarwinArm64 {
                registers.integer = align_general_to_even(registers.integer)?;
            }
            if registers.integer < 7 {
                let first = registers.integer;
                registers.integer += 2;
                vec![
                    TypedAbiLocation::register(abi, class, first)?,
                    TypedAbiLocation::register(abi, class, first + 1)?,
                ]
            } else {
                registers.integer = 8;
                let slot = crate::plan::arm64_scalar_slot(
                    stack,
                    value.layout,
                    abi == TargetAbi::DarwinArm64,
                )?;
                vec![TypedAbiLocation::Stack(slot); parts.len()]
            }
        },
        (
            TargetAbi::SysV | TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
            _,
        ) if !registers.can_fit(abi, class, parts.len()) => {
            let slot = if abi != TargetAbi::SysV {
                *registers.bank_mut(class) = 8;
                crate::plan::arm64_scalar_slot(stack, value.layout, abi == TargetAbi::DarwinArm64)?
            } else {
                super::sysv::reserve_stack(value.layout, stack)?
            };
            vec![TypedAbiLocation::Stack(slot); parts.len()]
        },
        _ => parts
            .iter()
            .map(|_| assign_location(abi, class, registers, stack, value.layout))
            .collect::<Result<Vec<_>, _>>()?,
    };
    let pieces = parts
        .into_iter()
        .zip(locations)
        .map(|((part, carrier, range), location)| {
            AbiPiece::new(
                vec![AbiSourceFragment::new(range, ByteOffset::new(0))],
                carrier,
                crate::plan::Extension::None,
                location,
                CoercionPath::root(),
                part,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    DirectTransport::new(CoercionShape::Scalar(scalar), pieces)
}

fn scalar_parts(
    scalar: AbiScalar,
    layout: ValueLayout,
) -> Result<Vec<(CoercionPart, AbiScalar, AbiByteRange)>, AbiError> {
    if scalar == AbiScalar::Integer(IntegerWidth::W128) {
        if layout.size() != 16 {
            return Err(invalid(
                "128-bit Jai scalar has an incompatible storage layout",
            ));
        }
        return Ok(vec![
            (
                CoercionPart::Low,
                AbiScalar::Integer(IntegerWidth::W64),
                AbiByteRange::within(0, 8, layout.size())?,
            ),
            (
                CoercionPart::High,
                AbiScalar::Integer(IntegerWidth::W64),
                AbiByteRange::within(8, 8, layout.size())?,
            ),
        ]);
    }
    if scalar.byte_size(8) != layout.size() {
        return Err(invalid(
            "Jai scalar representation disagrees with its storage layout",
        ));
    }
    Ok(vec![(
        CoercionPart::Whole,
        scalar,
        AbiByteRange::within(0, layout.size(), layout.size())?,
    )])
}

#[derive(Clone, Default)]
struct Registers {
    integer: u32,
    floating: u32,
    win64_position: u32,
    wasm_parameter: u32,
}

impl Registers {
    /// Reserve one physical argument, leaving an exhausted bank unchanged.
    fn reserve(
        &mut self,
        abi: TargetAbi,
        class: RegisterClass,
    ) -> Result<Option<TypedAbiLocation>, AbiError> {
        let (index, limit) = match abi {
            TargetAbi::Wasm => {
                let index = self.wasm_parameter;
                self.wasm_parameter = index
                    .checked_add(1)
                    .ok_or_else(|| invalid("wasm Jai parameter index overflows"))?;
                return Ok(Some(TypedAbiLocation::WasmParameter(ParameterIndex::new(
                    index,
                ))));
            },
            TargetAbi::Win64 => (
                &mut self.win64_position,
                u32::from(WIN64_ARGUMENT_POSITIONS),
            ),
            TargetAbi::SysV
            | TargetAbi::Aapcs64
            | TargetAbi::WindowsArm64
            | TargetAbi::DarwinArm64 => (
                self.bank_mut(class),
                bank_limit(abi, class).expect("independent banks"),
            ),
        };
        if *index >= limit {
            return Ok(None);
        }
        let location = TypedAbiLocation::register(abi, class, *index)?;
        *index += 1;
        Ok(Some(location))
    }

    fn can_fit(&self, abi: TargetAbi, class: RegisterClass, pieces: usize) -> bool {
        let Ok(count) = u32::try_from(pieces) else {
            return false;
        };
        let Some(limit) = bank_limit(abi, class) else {
            return false;
        };
        let used = match class {
            RegisterClass::GeneralPurpose => self.integer,
            RegisterClass::FloatingPoint => self.floating,
        };
        used.checked_add(count).is_some_and(|end| end <= limit)
    }

    fn bank_mut(&mut self, class: RegisterClass) -> &mut u32 {
        match class {
            RegisterClass::GeneralPurpose => &mut self.integer,
            RegisterClass::FloatingPoint => &mut self.floating,
        }
    }
}

/// Independent register banks; Win64 instead shares positional slots.
fn bank_limit(abi: TargetAbi, class: RegisterClass) -> Option<u32> {
    Some(u32::from(match (abi, class) {
        (TargetAbi::SysV, RegisterClass::GeneralPurpose) => SysVGpr::COUNT,
        (TargetAbi::SysV, RegisterClass::FloatingPoint) => SysVXmm::COUNT,
        (
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
            RegisterClass::GeneralPurpose,
        ) => 8,
        (
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
            RegisterClass::FloatingPoint,
        ) => Aarch64V::COUNT,
        _ => return None,
    }))
}

fn assign_location(
    abi: TargetAbi,
    class: RegisterClass,
    registers: &mut Registers,
    stack: &mut u64,
    layout: ValueLayout,
) -> Result<TypedAbiLocation, AbiError> {
    if let Some(location) = registers.reserve(abi, class)? {
        return Ok(location);
    }
    let slot = match abi {
        TargetAbi::SysV => super::sysv::reserve_stack(layout, stack)?,
        TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64 => {
            crate::plan::arm64_scalar_slot(stack, layout, abi == TargetAbi::DarwinArm64)?
        },
        TargetAbi::Win64 => {
            let offset = *stack;
            let size = u64::from(WIN64_SLOT_BYTES);
            *stack = stack
                .checked_add(size)
                .ok_or_else(|| invalid("Win64 outgoing stack area overflows"))?;
            TypedStackSlot::new(offset, size, size)?
        },
        TargetAbi::Wasm => unreachable!("wasm parameters have no stack fallback"),
    };
    Ok(TypedAbiLocation::Stack(slot))
}

fn align_general_to_even(index: u32) -> Result<u32, AbiError> {
    index
        .checked_add(index & 1)
        .ok_or_else(|| invalid("AAPCS64 general-register alignment overflows"))
}

fn pointer_layout() -> Result<ValueLayout, AbiError> {
    Ok(ValueLayout::new(8, Alignment::new(8)?))
}
