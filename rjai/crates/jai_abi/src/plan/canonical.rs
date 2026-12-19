use std::collections::BTreeSet;

use jai_semantic_model::{CallingConvention, TargetAbi, TargetSpec, TypeId};

use super::align_up;
use super::piece::{
    AbiPhysicalRegister, AbiScalar, Alignment, IntegerWidth, RegisterClass, TypedAbiLocation,
    TypedStackSlot, ValueLayout,
};
use super::transport::{
    AbiOutputSlot, AbiOutputSlots, IndirectPurpose, ParameterTransport, ReturnTransport,
};
use super::variadic::{ParameterCount, VariadicTransport};
use crate::AbiError;
use crate::classify::DenseLanes;

/// The ABI representation of one logical value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueKind {
    Scalar(AbiScalar),
    Aggregate,
    /// A Jai void value has a logical ordinal but no carrier.
    Marker,
}

/// The source type, storage layout, and ABI representation of one value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TypedValue {
    pub(crate) ty: TypeId,
    pub(crate) layout: ValueLayout,
    pub(crate) kind: ValueKind,
}

impl TypedValue {
    /// The source-language type represented by this value.
    pub const fn ty(self) -> TypeId {
        self.ty
    }

    /// The source-language storage layout.
    pub const fn layout(self) -> ValueLayout {
        self.layout
    }

    /// The ABI representation, including any logical marker.
    pub const fn kind(self) -> ValueKind {
        self.kind
    }

    /// A private scalar bool uses i1. In an output slot it occupies a byte.
    pub(crate) fn in_storage(mut self) -> Self {
        if self.kind == ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W1)) {
            self.kind = ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W8));
        }
        self
    }

    fn result_scalar(self) -> Result<AbiScalar, AbiError> {
        self.register_scalar()
            .ok_or_else(|| invalid("Jai direct result must be a register-sized scalar"))
    }

    pub(crate) fn register_scalar(self) -> Option<AbiScalar> {
        match self.kind {
            ValueKind::Scalar(scalar) if self.layout.size() <= 8 => Some(scalar),
            _ => None,
        }
    }
}

/// Private register results never coexist with output slots.
pub(crate) enum JaiResults {
    Registers {
        returns: Vec<TypedValue>,
        snapshot: Option<DenseLanes>,
    },
    Slots {
        returns: Vec<TypedValue>,
        slots: Vec<AbiOutputSlot>,
    },
}

impl JaiResults {
    fn transport(self, abi: TargetAbi) -> Result<(Vec<TypedValue>, ReturnTransport), AbiError> {
        use super::{
            AbiByteRange, AbiPiece, AbiSourceFragment, ByteOffset, CoercionPart, CoercionPath,
            CoercionShape, DirectTransport, Extension,
        };
        let (returns, snapshot) = match self {
            Self::Registers { returns, snapshot } => (returns, snapshot),
            Self::Slots { returns, slots } => {
                let transport = if slots.is_empty() {
                    ReturnTransport::Void
                } else {
                    ReturnTransport::JaiOutputSlots(AbiOutputSlots::new(slots)?)
                };
                return Ok((returns, transport));
            },
        };
        let shape = {
            let mut payloads = result_payloads(&returns).map(|(_, value)| value);
            (payloads.next(), payloads.next(), payloads.next(), snapshot)
        };
        let transport = match shape {
            (Some(first), Some(second), None, None) => {
                let locations =
                    result_registers(abi, first.result_scalar()?, second.result_scalar()?)?;
                ReturnTransport::JaiScalarPair(locations)
            },
            (Some(value), None, None, Some(lanes)) if value.kind == ValueKind::Aggregate => {
                let direct = match lanes {
                    DenseLanes::One(scalar) => {
                        lanes.transport(value.layout, &[result_location(
                            abi,
                            scalar.register_class(),
                        )?])?
                    },
                    DenseLanes::Two([a, b]) => {
                        lanes.transport(value.layout, &result_registers(abi, a, b)?)?
                    },
                };
                validate_snapshot(&direct, value.layout)?;
                ReturnTransport::Direct(direct)
            },
            (Some(value), None, None, None) => {
                let scalar = value.result_scalar()?;
                let size = value.layout.size();
                let location = result_location(abi, scalar.register_class())?;
                let piece = AbiPiece::new(
                    vec![AbiSourceFragment::new(
                        AbiByteRange::within(0, size, size)?,
                        ByteOffset::new(0),
                    )],
                    scalar,
                    Extension::None,
                    location,
                    CoercionPath::root(),
                    CoercionPart::Whole,
                )?;
                let direct = DirectTransport::new(CoercionShape::Scalar(scalar), vec![piece])?;
                ReturnTransport::Direct(direct)
            },
            _ => return Err(invalid("invalid Jai register result shape")),
        };
        Ok((returns, transport))
    }
}

fn result_payloads(returns: &[TypedValue]) -> impl Iterator<Item = (usize, TypedValue)> + '_ {
    returns
        .iter()
        .copied()
        .enumerate()
        .filter(|(_, value)| value.kind != ValueKind::Marker)
}

fn result_location(abi: TargetAbi, class: RegisterClass) -> Result<TypedAbiLocation, AbiError> {
    match abi {
        TargetAbi::Wasm => Ok(TypedAbiLocation::WasmResult),
        _ => TypedAbiLocation::register(abi, class, 0),
    }
}

/// The two return registers have independent class cursors, including on Win64.
fn result_registers(
    abi: TargetAbi,
    first: AbiScalar,
    second: AbiScalar,
) -> Result<[TypedAbiLocation; 2], AbiError> {
    let (a, b) = (first.register_class(), second.register_class());
    Ok([
        TypedAbiLocation::register(abi, a, 0)?,
        TypedAbiLocation::register(abi, b, u32::from(a == b))?,
    ])
}

impl DenseLanes {
    /// A snapshot uses the same complete, typed storage decomposition in
    /// either direction. Only the register assignment differs.
    pub(crate) fn transport(
        self,
        layout: ValueLayout,
        locations: &[TypedAbiLocation],
    ) -> Result<super::DirectTransport, AbiError> {
        use super::{
            AbiByteRange, AbiPiece, AbiSourceFragment, ByteOffset, CoercionField, CoercionPart,
            CoercionPath, CoercionShape, DirectTransport, Extension,
        };
        if locations.len() != self.as_slice().len() {
            return Err(invalid("snapshot lane count disagrees with location count"));
        }
        let mut fields = Vec::with_capacity(self.as_slice().len());
        let mut pieces = Vec::with_capacity(self.as_slice().len());
        let mut offset = 0;
        for (index, &scalar) in self.as_slice().iter().enumerate() {
            let range = AbiByteRange::within(offset, scalar.byte_size(8), layout.size())?;
            fields.push(CoercionField::new(
                range.offset(),
                CoercionShape::Scalar(scalar),
            ));
            pieces.push(AbiPiece::new(
                vec![AbiSourceFragment::new(range, ByteOffset::new(0))],
                scalar,
                Extension::None,
                locations[index],
                CoercionPath::root().child(index as u32),
                CoercionPart::Whole,
            )?);
            offset = range.end();
        }
        if offset != layout.size() {
            return Err(invalid("Jai snapshot lanes must cover storage"));
        }
        DirectTransport::new(CoercionShape::structure(fields)?, pieces)
    }
}

/// One formal value and its exact transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedParameter {
    pub(crate) value: TypedValue,
    pub(crate) transport: ParameterTransport,
}

impl TypedParameter {
    /// The logical source value represented by this parameter.
    pub const fn value(&self) -> TypedValue {
        self.value
    }

    /// The exact register, stack, or indirect transport.
    pub fn transport(&self) -> &ParameterTransport {
        &self.transport
    }
}

/// Immutable, target-qualified transport decisions for one native call shape.
///
/// Constructed and validated once by `jai_abi`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalAbiPlan {
    pub(crate) target: TargetSpec,
    pub(crate) convention: CallingConvention,
    pub(crate) context: Option<TypedAbiLocation>,
    pub(crate) fixed_parameter_count: ParameterCount,
    pub(crate) parameters: Vec<TypedParameter>,
    pub(crate) returns: Vec<TypedValue>,
    pub(crate) return_transport: ReturnTransport,
    pub(crate) variadic: VariadicTransport,
    pub(crate) stack_size: u32,
}

impl CanonicalAbiPlan {
    /// The target whose physical ABI locations appear in this plan.
    pub fn target(&self) -> &TargetSpec {
        &self.target
    }

    /// The selected calling convention.
    pub const fn convention(&self) -> CallingConvention {
        self.convention
    }

    /// The Context pointer location, when this is a Jai call with Context.
    pub const fn context(&self) -> Option<TypedAbiLocation> {
        self.context
    }

    /// The number of fixed formals before any C variadic actuals.
    pub const fn fixed_parameter_count(&self) -> ParameterCount {
        self.fixed_parameter_count
    }

    /// Logical fixed parameters followed by the actual C variadic tail.
    pub fn parameters(&self) -> &[TypedParameter] {
        &self.parameters
    }

    /// The logical result values in source order.
    pub fn returns(&self) -> &[TypedValue] {
        &self.returns
    }

    /// Non-marker results with their original ordinals, in source order.
    /// The transport still determines whether C carries an empty aggregate.
    pub fn result_payloads(&self) -> impl Iterator<Item = (usize, TypedValue)> + '_ {
        result_payloads(&self.returns)
    }

    /// The direct, indirect, void, or Jai output-slot result transport.
    pub fn return_transport(&self) -> &ReturnTransport {
        &self.return_transport
    }

    /// Target-specific variadic metadata and per-actual promotion decisions.
    pub fn variadic(&self) -> &VariadicTransport {
        &self.variadic
    }

    /// The outgoing stack extent, including target call-frame requirements.
    pub const fn stack_size(&self) -> u32 {
        self.stack_size
    }

    /// The physical input order derived from this call's canonical transports.
    /// Output destinations form one contiguous group in payload order:
    /// a single leading C sret pointer or trailing Jai payload pointers.
    pub fn operands(&self) -> impl Iterator<Item = super::AbiOperandRole> + '_ {
        let hidden_sret = matches!(&self.return_transport, ReturnTransport::Indirect(_));
        let outputs = if matches!(self.return_transport, ReturnTransport::JaiOutputSlots(_)) {
            self.returns()
        } else {
            &[]
        };
        hidden_sret
            .then_some(super::AbiOperandRole::HiddenSret)
            .into_iter()
            .chain(self.context.map(|_| super::AbiOperandRole::Context))
            .chain((0..self.parameters.len()).map(super::AbiOperandRole::Parameter))
            .chain(
                matches!(&self.variadic, VariadicTransport::WasmBuffer(_))
                    .then_some(super::AbiOperandRole::VariadicBuffer),
            )
            .chain(result_payloads(outputs).map(|(index, _)| super::AbiOperandRole::Result(index)))
    }
}

impl CanonicalAbiPlan {
    /// `%al` in a SysV variadic call; zero on other call shapes.
    pub fn vector_register_count(&self) -> u8 {
        match self.variadic() {
            VariadicTransport::NativeTail(tail) => tail.vector_register_count().get(),
            _ => 0,
        }
    }

    fn finish(self) -> Result<Self, AbiError> {
        if matches!(self.target.abi(), TargetAbi::SysV | TargetAbi::Win64) {
            self.validate_x64_locations()?;
        }
        Ok(self)
    }

    fn validate_x64_locations(&self) -> Result<(), AbiError> {
        let mut registers = std::collections::BTreeMap::new();
        let mut ranges = Vec::new();
        let mut claim = |location, owner: super::AbiOperandRole| {
            validate_target_location(location, self.target.abi())?;
            match location {
                TypedAbiLocation::Register(reg) => {
                    if registers
                        .insert(reg, owner)
                        .is_some_and(|previous| previous != owner)
                    {
                        return Err(invalid("input register assigned more than once"));
                    }
                },
                TypedAbiLocation::Stack(slot) => {
                    let start = slot.offset().get();
                    let end = start + slot.size().get();
                    if end > u64::from(self.stack_size) {
                        return Err(invalid("input stack slot exceeds call area"));
                    }
                    ranges.push((start, end, owner));
                },
                _ => unreachable!("x64 location was validated"),
            }
            Ok(())
        };
        let pointer = |loc: TypedAbiLocation| {
            if !loc.is_pointer_input()
                || matches!(loc, TypedAbiLocation::Stack(slot) if slot.size().get() != 8 || slot.alignment().get() != 8)
            {
                return Err(invalid("invalid x64 pointer input"));
            }
            Ok(loc)
        };
        if let Some(ctx) = self.context {
            claim(pointer(ctx)?, super::AbiOperandRole::Context)?;
        }
        for (index, p) in self.parameters.iter().enumerate() {
            let role = super::AbiOperandRole::Parameter(index);
            match &p.transport {
                ParameterTransport::Direct(d) => {
                    for piece in d.pieces() {
                        check_x64_piece(piece, p.value.layout)?;
                        claim(piece.location(), role)?;
                    }
                },
                ParameterTransport::ByValStack(b) => {
                    claim(TypedAbiLocation::Stack(b.stack()), role)?
                },
                ParameterTransport::Indirect(i) => claim(pointer(i.pointer())?, role)?,
                ParameterTransport::Ignore => {},
            }
        }
        match &self.return_transport {
            ReturnTransport::JaiOutputSlots(slots) => {
                for ((index, _), slot) in self.result_payloads().zip(slots.slots()) {
                    claim(
                        pointer(slot.pointer())?,
                        super::AbiOperandRole::Result(index),
                    )?;
                }
            },
            ReturnTransport::Indirect(i) => {
                claim(pointer(i.pointer())?, super::AbiOperandRole::HiddenSret)?
            },
            ReturnTransport::Direct(d) => {
                let (_, value) = self
                    .result_payloads()
                    .next()
                    .ok_or_else(|| invalid("missing direct result"))?;
                for piece in d.pieces() {
                    validate_target_location(piece.location(), self.target.abi())?;
                    if !matches!(piece.location(), TypedAbiLocation::Register(_)) {
                        return Err(invalid("direct x64 result must be in registers"));
                    }
                    check_x64_piece(piece, value.layout)?;
                }
            },
            // The Jai constructor assigns both result registers; neither is an input.
            ReturnTransport::Void | ReturnTransport::JaiScalarPair(_) => {},
        }
        ranges.sort_unstable();
        ranges.dedup(); // pieces of one logical value may share a stack object
        if ranges
            .array_windows()
            .any(|[first, second]| first.1 > second.0)
        {
            return Err(invalid("overlapping input stack slots"));
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C ABI plan validates independent target, parameter, return, and stack facts"
    )]
    pub(crate) fn new_c(
        target: TargetSpec,
        context: Option<TypedAbiLocation>,
        fixed_parameter_count: ParameterCount,
        parameters: Vec<TypedParameter>,
        returns: Vec<TypedValue>,
        return_transport: ReturnTransport,
        variadic: VariadicTransport,
        stack_size: u32,
    ) -> Result<Self, AbiError> {
        if !matches!(
            target.abi(),
            TargetAbi::SysV
                | TargetAbi::Win64
                | TargetAbi::Aapcs64
                | TargetAbi::WindowsArm64
                | TargetAbi::DarwinArm64
                | TargetAbi::Wasm
        ) || context.is_some()
            || (target.abi() != TargetAbi::Wasm
                && fixed_parameter_count.get() as usize > parameters.len())
            || !stack_size.is_multiple_of(16)
        {
            return Err(invalid("invalid C plan header"));
        }
        let fixed_count = fixed_parameter_count.get() as usize;
        match &variadic {
            VariadicTransport::None if fixed_count == parameters.len() => {},
            VariadicTransport::NativeTail(tail) => {
                if target.abi() == TargetAbi::Wasm
                    || tail.fixed_parameter_count().get() as usize != fixed_count
                    || tail.promotions().len() != parameters.len() - fixed_count
                {
                    return Err(invalid("C variadic boundary is inconsistent"));
                }
                for (promotion, parameter) in
                    tail.promotions().iter().zip(&parameters[fixed_count..])
                {
                    if promotion.promoted_type() != parameter.value.ty {
                        return Err(invalid(
                            "C variadic promotion type disagrees with its tail parameter",
                        ));
                    }
                }
            },
            VariadicTransport::WasmBuffer(_)
                if target.abi() == TargetAbi::Wasm && fixed_count == parameters.len() => {},
            VariadicTransport::None | VariadicTransport::WasmBuffer(_) => {
                return Err(invalid("C variadic boundary is inconsistent"));
            },
        }
        match (&return_transport, returns.as_slice()) {
            (ReturnTransport::Void, []) | (ReturnTransport::Direct(_), [_]) => {},
            (ReturnTransport::Void, [value])
                if value.layout.size() == 0 && value.kind == ValueKind::Aggregate => {},
            (ReturnTransport::Indirect(result), [value])
                if result.result() == value.ty && result.layout() == value.layout => {},
            _ => return Err(invalid("C result transport is inconsistent")),
        }
        for parameter in &parameters {
            validate_c_value(parameter.value, &target)?;
            match &parameter.transport {
                ParameterTransport::ByValStack(transport)
                    if transport.pointee() != parameter.value.ty
                        || transport.layout() != parameter.value.layout =>
                {
                    return Err(invalid("byval source disagrees with its value layout"));
                },
                ParameterTransport::Indirect(transport)
                    if transport.pointee() != parameter.value.ty
                        || transport.layout() != parameter.value.layout =>
                {
                    return Err(invalid(
                        "SysV indirect source disagrees with its value layout",
                    ));
                },
                _ => {},
            }
        }
        for value in &returns {
            validate_c_value(*value, &target)?;
        }
        if target.abi() == TargetAbi::Wasm {
            validate_wasm_c_plan(
                &parameters,
                &returns,
                &return_transport,
                fixed_count,
                &variadic,
            )?;
        } else if matches!(
            target.abi(),
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64
        ) {
            validate_aapcs64_c_plan(
                target.abi(),
                &parameters,
                &returns,
                &return_transport,
                &variadic,
                stack_size,
            )?;
        }
        Self {
            target,
            convention: CallingConvention::C,
            context,
            fixed_parameter_count,
            parameters,
            returns,
            return_transport,
            variadic,
            stack_size,
        }
        .finish()
    }

    pub(crate) fn new_jai(
        target: TargetSpec,
        context: Option<TypedAbiLocation>,
        parameters: Vec<TypedParameter>,
        results: JaiResults,
        stack_size: u32,
    ) -> Result<Self, AbiError> {
        let abi = target.abi();
        if !matches!(
            abi,
            TargetAbi::SysV
                | TargetAbi::Win64
                | TargetAbi::Aapcs64
                | TargetAbi::WindowsArm64
                | TargetAbi::DarwinArm64
                | TargetAbi::Wasm
        ) || !stack_size.is_multiple_of(16)
            || !matches!(
                (abi, context),
                (_, None)
                    | (
                        TargetAbi::SysV,
                        Some(TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(_)))
                    )
                    | (
                        TargetAbi::Win64,
                        Some(TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(_)))
                    )
                    | (
                        TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
                        Some(TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(_)))
                    )
                    | (TargetAbi::Wasm, Some(TypedAbiLocation::WasmParameter(_)))
            )
        {
            return Err(invalid("invalid Jai plan header"));
        }

        let fixed_parameter_count = ParameterCount::new(
            u32::try_from(parameters.len())
                .map_err(|_| invalid("Jai parameter count exceeds the plan range"))?,
        );
        let (returns, return_transport) = results.transport(abi)?;

        if let Some(location) = context {
            validate_jai_pointer_location(location, abi)?;
        }
        for parameter in &parameters {
            validate_value(parameter.value, &target)?;
            match (&parameter.value.kind, &parameter.transport) {
                (ValueKind::Marker, ParameterTransport::Ignore) => {},
                (ValueKind::Scalar(scalar), ParameterTransport::Direct(direct))
                    if direct.shape() == &super::coercion::CoercionShape::Scalar(*scalar) =>
                {
                    for piece in direct.pieces() {
                        validate_target_location(piece.location(), abi)?;
                    }
                },
                (ValueKind::Aggregate, ParameterTransport::Direct(direct)) => {
                    validate_snapshot(direct, parameter.value.layout)?;
                    for piece in direct.pieces() {
                        validate_target_location(piece.location(), abi)?;
                    }
                },
                (ValueKind::Aggregate, ParameterTransport::Indirect(indirect))
                    if indirect.pointee() == parameter.value.ty
                        && indirect.layout() == parameter.value.layout
                        && matches!(
                            indirect.purpose(),
                            IndirectPurpose::Snapshot | IndirectPurpose::DescriptorAlias
                        ) =>
                {
                    validate_jai_pointer_location(indirect.pointer(), abi)?;
                },
                _ => return Err(invalid("Jai parameter has an invalid value transport")),
            }
        }
        let (slots, require_slots): (&[AbiOutputSlot], bool) = match &return_transport {
            ReturnTransport::JaiOutputSlots(slots) => (slots.slots(), true),
            ReturnTransport::Void => (&[], true), // every logical result must be a marker
            ReturnTransport::Direct(_) | ReturnTransport::JaiScalarPair(_) => (&[], false),
            ReturnTransport::Indirect(_) => unreachable!(),
        };
        let mut destinations = slots.iter();
        for &value in &returns {
            validate_value(value, &target)?;
            if require_slots && value.kind != ValueKind::Marker {
                let slot = destinations
                    .next()
                    .ok_or_else(|| invalid("missing Jai output slot"))?;
                if slot.result() != value.ty || slot.layout() != value.layout {
                    return Err(invalid("Jai output slot disagrees with its result layout"));
                }
                validate_jai_pointer_location(slot.pointer(), abi)?;
            }
        }
        if destinations.next().is_some() {
            return Err(invalid("unexpected Jai output slot"));
        }
        match abi {
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64 => {
                validate_aapcs64_jai_plan(abi, context, &parameters, slots, stack_size)?;
            },
            TargetAbi::Wasm => {
                validate_wasm_jai_plan(context, &parameters, slots, stack_size)?;
            },
            TargetAbi::SysV | TargetAbi::Win64 => {},
        }

        Self {
            target,
            convention: CallingConvention::Jai,
            context,
            fixed_parameter_count,
            parameters,
            returns,
            return_transport,
            variadic: VariadicTransport::None,
            stack_size,
        }
        .finish()
    }
}

fn validate_snapshot(direct: &super::DirectTransport, layout: ValueLayout) -> Result<(), AbiError> {
    use super::{CoercionShape, Extension};
    let CoercionShape::Struct(fields) = direct.shape() else {
        return Err(invalid("Jai snapshot needs scalar lanes"));
    };
    if !(1..=2).contains(&fields.len()) || fields.len() != direct.pieces().len() {
        return Err(invalid("Jai snapshot needs one or two lanes"));
    }
    let mut offset = 0;
    for (index, (field, piece)) in fields.iter().zip(direct.pieces()).enumerate() {
        let [fragment] = piece.source_fragments() else {
            return Err(invalid("Jai snapshot lane needs one source fragment"));
        };
        if matches!(piece.location(), TypedAbiLocation::Stack(_))
            || matches!(
                piece.carrier(),
                AbiScalar::Integer(IntegerWidth::W1 | IntegerWidth::W128)
            )
            || field.shape() != &CoercionShape::Scalar(piece.carrier())
            || field.offset().get() != offset
            || piece.path().indices() != [index as u32]
            || piece.extension() != Extension::None
            || fragment.source().offset().get() != offset
            || fragment.source().size().get() != piece.carrier().byte_size(8)
        {
            return Err(invalid("invalid Jai snapshot lane"));
        }
        offset = fragment.source().end();
    }
    if offset != layout.size() {
        return Err(invalid("Jai snapshot lanes must cover storage"));
    }
    Ok(())
}

fn check_x64_piece(piece: &super::AbiPiece, layout: ValueLayout) -> Result<(), AbiError> {
    if piece
        .source_fragments()
        .iter()
        .any(|f| f.source().end() > layout.size())
    {
        return Err(invalid("direct fragment exceeds source layout"));
    }
    Ok(())
}

fn validate_wasm_c_plan(
    parameters: &[TypedParameter],
    returns: &[TypedValue],
    return_transport: &ReturnTransport,
    fixed_count: usize,
    variadic: &VariadicTransport,
) -> Result<(), AbiError> {
    if fixed_count != parameters.len() {
        return Err(invalid(
            "wasm C plans keep variadic actuals in the buffer, not parameter records",
        ));
    }

    let mut next_parameter: usize = match (returns, return_transport) {
        ([], ReturnTransport::Void) => 0,
        ([value], ReturnTransport::Void)
            if value.layout.size() == 0 && value.kind == ValueKind::Aggregate =>
        {
            0
        },
        ([value], ReturnTransport::Direct(direct)) => {
            if direct.shape()
                == &super::coercion::CoercionShape::Scalar(AbiScalar::Integer(
                    super::piece::IntegerWidth::W128,
                ))
                || value.kind
                    == ValueKind::Scalar(AbiScalar::Integer(super::piece::IntegerWidth::W128))
            {
                return Err(invalid(
                    "wasm i128 results require an explicit hidden result pointer",
                ));
            }
            if direct
                .pieces()
                .iter()
                .any(|piece| piece.location() != TypedAbiLocation::WasmResult)
            {
                return Err(invalid("wasm direct result has a non-result location"));
            }
            0
        },
        ([value], ReturnTransport::Indirect(result))
            if result.result() == value.ty
                && result.layout() == value.layout
                && result.pointer()
                    == TypedAbiLocation::WasmParameter(super::piece::ParameterIndex::new(0)) =>
        {
            1
        },
        _ => return Err(invalid("wasm result transport is inconsistent")),
    };

    for parameter in parameters {
        match &parameter.transport {
            ParameterTransport::Ignore
                if parameter.value.layout.size() == 0
                    && parameter.value.kind == ValueKind::Aggregate => {},
            ParameterTransport::Direct(direct) => {
                for piece in direct.pieces() {
                    if piece.location()
                        != TypedAbiLocation::WasmParameter(super::piece::ParameterIndex::new(
                            u32::try_from(next_parameter).map_err(|_| {
                                invalid("wasm parameter index exceeds the plan range")
                            })?,
                        ))
                    {
                        return Err(invalid(
                            "wasm direct parameters do not use consecutive parameter indices",
                        ));
                    }
                    next_parameter = next_parameter
                        .checked_add(1)
                        .ok_or_else(|| invalid("wasm parameter index overflows"))?;
                }
            },
            ParameterTransport::Indirect(indirect)
                if indirect.pointee() == parameter.value.ty
                    && indirect.layout() == parameter.value.layout
                    && indirect.purpose() == IndirectPurpose::CCallerCopyByVal
                    && indirect.temporary_alignment().is_some() =>
            {
                if indirect.pointer()
                    != TypedAbiLocation::WasmParameter(super::piece::ParameterIndex::new(
                        u32::try_from(next_parameter)
                            .map_err(|_| invalid("wasm parameter index exceeds the plan range"))?,
                    ))
                {
                    return Err(invalid(
                        "wasm indirect parameter does not use its next parameter index",
                    ));
                }
                next_parameter = next_parameter
                    .checked_add(1)
                    .ok_or_else(|| invalid("wasm parameter index overflows"))?;
            },
            ParameterTransport::ByValStack(_) | ParameterTransport::Indirect(_) => {
                return Err(invalid(
                    "wasm C parameter has an invalid indirect transport",
                ));
            },
            ParameterTransport::Ignore => {
                return Err(invalid("only empty wasm C records may be ignored"));
            },
        }
    }

    match variadic {
        VariadicTransport::None => {},
        VariadicTransport::WasmBuffer(buffer) => {
            if buffer.pointer()
                != TypedAbiLocation::WasmParameter(super::piece::ParameterIndex::new(
                    u32::try_from(next_parameter)
                        .map_err(|_| invalid("wasm parameter index exceeds the plan range"))?,
                ))
            {
                return Err(invalid(
                    "wasm variadic buffer pointer must follow all fixed parameters",
                ));
            }
        },
        VariadicTransport::NativeTail(_) => {
            return Err(invalid("wasm C plans cannot use a native variadic tail"));
        },
    }
    Ok(())
}

fn validate_aapcs64_c_plan(
    abi: TargetAbi,
    parameters: &[TypedParameter],
    returns: &[TypedValue],
    return_transport: &ReturnTransport,
    variadic: &VariadicTransport,
    stack_size: u32,
) -> Result<(), AbiError> {
    let mut input_registers = BTreeSet::new();
    let mut output_registers = BTreeSet::new();
    let mut input_stack = Vec::new();

    if let ReturnTransport::Indirect(result) = return_transport
        && (result.pointer()
            != TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(
                super::piece::Aarch64X::new(8)?,
            ))
            || result.pointer_echo() != super::transport::ReturnPointerEcho::Void)
    {
        return Err(invalid(
            "AAPCS64 indirect result must use x8 without an echo",
        ));
    }

    let windows_variadic =
        abi == TargetAbi::WindowsArm64 && matches!(variadic, VariadicTransport::NativeTail(_));
    for (index, parameter) in parameters.iter().enumerate() {
        let anonymous = abi == TargetAbi::DarwinArm64
            && matches!(variadic, VariadicTransport::NativeTail(tail) if index >= tail.fixed_parameter_count().get() as usize);
        let validate_tail = |location| {
            if windows_variadic
                && matches!(
                    location,
                    TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(_))
                )
            {
                return Err(invalid(
                    "Windows ARM64 variadic arguments cannot use V registers",
                ));
            }
            if anonymous
                && !matches!(location, TypedAbiLocation::Stack(slot) if slot.alignment().get() >= 8 && slot.size().get().is_multiple_of(8))
            {
                return Err(invalid(
                    "Darwin ARM64 variadic arguments require whole stack slots",
                ));
            }
            Ok(())
        };
        match &parameter.transport {
            ParameterTransport::Ignore
                if parameter.value.layout.size() == 0
                    && parameter.value.kind == ValueKind::Aggregate => {},
            ParameterTransport::Direct(direct) => {
                let is_hfa = matches!(direct.shape(), super::coercion::CoercionShape::Array {
                    element: AbiScalar::Float32 | AbiScalar::Float64,
                    ..
                });
                if is_hfa && windows_variadic {
                    return Err(invalid(
                        "Windows ARM64 variadic aggregates use ordinary composite transport",
                    ));
                }
                if (is_hfa && abi == TargetAbi::Aapcs64) != direct.aapcs64_hfa_alignment().is_some()
                {
                    return Err(invalid(
                        "AAPCS64 HFA transport must retain its alignstack requirement",
                    ));
                }
                let mut value_registers = BTreeSet::new();
                let mut value_stack = BTreeSet::new();
                for piece in direct.pieces() {
                    validate_tail(piece.location())?;
                    match piece.location() {
                        TypedAbiLocation::Register(register) => {
                            if !aapcs64_argument_register(register)
                                || !value_registers.insert(register)
                                || !input_registers.insert(register)
                            {
                                return Err(invalid(
                                    "AAPCS64 parameter uses an unavailable or duplicate register",
                                ));
                            }
                        },
                        TypedAbiLocation::Stack(slot) => {
                            value_stack.insert(slot);
                        },
                        TypedAbiLocation::WasmParameter(_) | TypedAbiLocation::WasmResult => {
                            return Err(invalid("AAPCS64 parameter uses a wasm physical location"));
                        },
                    }
                }
                for slot in value_stack {
                    claim_aapcs64_stack(slot, stack_size, &mut input_stack)?;
                }
            },
            ParameterTransport::Indirect(indirect)
                if indirect.pointee() == parameter.value.ty
                    && indirect.layout() == parameter.value.layout
                    && indirect.purpose() == IndirectPurpose::CCallerCopy
                    && indirect.temporary_alignment().is_some() =>
            {
                validate_tail(indirect.pointer())?;
                match indirect.pointer() {
                    TypedAbiLocation::Register(register)
                        if aapcs64_argument_register(register)
                            && input_registers.insert(register) => {},
                    TypedAbiLocation::Stack(slot) => {
                        claim_aapcs64_stack(slot, stack_size, &mut input_stack)?;
                    },
                    _ => return Err(invalid("AAPCS64 caller copy has no argument pointer")),
                }
            },
            ParameterTransport::ByValStack(_) | ParameterTransport::Indirect(_) => {
                return Err(invalid(
                    "AAPCS64 C parameter has an invalid indirect transport",
                ));
            },
            ParameterTransport::Ignore => {
                return Err(invalid("only empty AAPCS64 C records may be ignored"));
            },
        }
    }

    if !super::disjoint_ranges(input_stack) {
        return Err(invalid(
            "AAPCS64 stack range overlaps or exceeds the outgoing call area",
        ));
    }
    match (returns, return_transport) {
        ([], ReturnTransport::Void) => {},
        ([value], ReturnTransport::Void)
            if value.layout.size() == 0 && value.kind == ValueKind::Aggregate => {},
        ([_value], ReturnTransport::Direct(direct)) => {
            if direct.aapcs64_hfa_alignment().is_some() {
                return Err(invalid(
                    "AAPCS64 HFA results do not have an alignstack input",
                ));
            }
            for piece in direct.pieces() {
                match piece.location() {
                    TypedAbiLocation::Register(register)
                        if aapcs64_result_register(register)
                            && output_registers.insert(register) => {},
                    _ => {
                        return Err(invalid(
                            "AAPCS64 direct result uses an unavailable result register",
                        ));
                    },
                }
            }
        },
        ([value], ReturnTransport::Indirect(result))
            if result.result() == value.ty
                && result.layout() == value.layout
                && result.pointer()
                    == TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(
                        super::piece::Aarch64X::new(8)?,
                    )) => {},
        _ => return Err(invalid("AAPCS64 result transport is inconsistent")),
    }

    match variadic {
        VariadicTransport::None => {},
        VariadicTransport::NativeTail(tail)
            if tail.vector_register_count().get() == 0 && tail.win64_float_mirrors().is_empty() => {
        },
        VariadicTransport::NativeTail(_) => {
            return Err(invalid(
                "AAPCS64 variadic plans carry no SysV or Win64 metadata",
            ));
        },
        VariadicTransport::WasmBuffer(_) => {
            return Err(invalid("AAPCS64 C plans cannot use a wasm variadic buffer"));
        },
    }
    Ok(())
}

fn aapcs64_argument_register(register: AbiPhysicalRegister) -> bool {
    match register {
        AbiPhysicalRegister::Aarch64X(register) => register.index() < 8,
        AbiPhysicalRegister::Aarch64V(_) => true,
        _ => false,
    }
}

fn aapcs64_result_register(register: AbiPhysicalRegister) -> bool {
    aapcs64_argument_register(register)
}

fn claim_aapcs64_stack(
    slot: TypedStackSlot,
    stack_size: u32,
    used: &mut Vec<(u64, u64)>,
) -> Result<(), AbiError> {
    let start = slot.offset().get();
    let end = start
        .checked_add(slot.size().get())
        .ok_or_else(|| invalid("AAPCS64 stack range overflows"))?;
    if end > u64::from(stack_size) {
        return Err(invalid(
            "AAPCS64 stack range overlaps or exceeds the outgoing call area",
        ));
    }
    used.push((start, end));
    Ok(())
}

struct JaiAapcs64Cursor {
    abi: TargetAbi,
    general: u32,
    floating: u32,
    stack: u64,
}

impl JaiAapcs64Cursor {
    fn new(abi: TargetAbi) -> Self {
        Self {
            abi,
            general: 0,
            floating: 0,
            stack: 0,
        }
    }

    fn next_pointer(&mut self) -> Result<TypedAbiLocation, AbiError> {
        self.next_general(ValueLayout::new(8, Alignment::new(8)?))
    }

    fn next_scalar(
        &mut self,
        scalar: AbiScalar,
        layout: ValueLayout,
    ) -> Result<Vec<TypedAbiLocation>, AbiError> {
        if scalar == AbiScalar::Integer(IntegerWidth::W128) {
            if self.abi != TargetAbi::DarwinArm64 {
                self.general = self
                    .general
                    .checked_add(self.general & 1)
                    .ok_or_else(|| invalid("AAPCS64 Jai register alignment overflows"))?;
            }
            if self.general < 7 {
                let first = self.general;
                self.general += 2;
                return Ok(vec![
                    TypedAbiLocation::register(self.abi, RegisterClass::GeneralPurpose, first)?,
                    TypedAbiLocation::register(self.abi, RegisterClass::GeneralPurpose, first + 1)?,
                ]);
            }
            self.general = 8;
            let stack = self.next_stack(layout)?;
            return Ok(vec![stack; 2]);
        }
        Ok(vec![self.next_lane(scalar, layout)?])
    }

    fn next_lane(
        &mut self,
        scalar: AbiScalar,
        layout: ValueLayout,
    ) -> Result<TypedAbiLocation, AbiError> {
        match scalar.register_class() {
            RegisterClass::GeneralPurpose => self.next_general(layout),
            RegisterClass::FloatingPoint => self.next_floating(layout),
        }
    }

    fn next_general(&mut self, layout: ValueLayout) -> Result<TypedAbiLocation, AbiError> {
        if self.general < 8 {
            let location =
                TypedAbiLocation::register(self.abi, RegisterClass::GeneralPurpose, self.general)?;
            self.general += 1;
            Ok(location)
        } else {
            self.general = 8;
            self.next_stack(layout)
        }
    }

    fn next_floating(&mut self, layout: ValueLayout) -> Result<TypedAbiLocation, AbiError> {
        if self.floating < 8 {
            let location =
                TypedAbiLocation::register(self.abi, RegisterClass::FloatingPoint, self.floating)?;
            self.floating += 1;
            Ok(location)
        } else {
            self.floating = 8;
            self.next_stack(layout)
        }
    }

    fn next_stack(&mut self, layout: ValueLayout) -> Result<TypedAbiLocation, AbiError> {
        Ok(TypedAbiLocation::Stack(super::arm64_scalar_slot(
            &mut self.stack,
            layout,
            self.abi == TargetAbi::DarwinArm64,
        )?))
    }

    fn stack_size(&self) -> Result<u32, AbiError> {
        u32::try_from(align_up(self.stack, 16)?)
            .map_err(|_| invalid("AAPCS64 Jai stack area exceeds the plan range"))
    }
}

fn validate_aapcs64_jai_plan(
    abi: TargetAbi,
    context: Option<TypedAbiLocation>,
    parameters: &[TypedParameter],
    slots: &[AbiOutputSlot],
    stack_size: u32,
) -> Result<(), AbiError> {
    let mut cursor = JaiAapcs64Cursor::new(abi);
    if let Some(location) = context
        && location != cursor.next_pointer()?
    {
        return Err(invalid("AAPCS64 Jai Context is out of argument order"));
    }
    for parameter in parameters {
        match (&parameter.value.kind, &parameter.transport) {
            (ValueKind::Marker, ParameterTransport::Ignore) => {},
            (ValueKind::Scalar(scalar), ParameterTransport::Direct(direct)) => {
                let expected = cursor.next_scalar(*scalar, parameter.value.layout)?;
                validate_jai_direct_locations(direct, *scalar, &expected)?;
            },
            (ValueKind::Aggregate, ParameterTransport::Direct(direct)) => {
                for piece in direct.pieces() {
                    if piece.location()
                        != cursor.next_lane(piece.carrier(), parameter.value.layout)?
                    {
                        return Err(invalid("AAPCS64 Jai snapshot lane is out of order"));
                    }
                }
            },
            (ValueKind::Aggregate, ParameterTransport::Indirect(indirect)) => {
                if indirect.pointer() != cursor.next_pointer()? {
                    return Err(invalid("AAPCS64 Jai indirect parameter is out of order"));
                }
            },
            _ => return Err(invalid("AAPCS64 Jai parameter transport is inconsistent")),
        }
    }
    for slot in slots {
        if slot.pointer() != cursor.next_pointer()? {
            return Err(invalid("AAPCS64 Jai output slot is out of argument order"));
        }
    }
    if cursor.stack_size()? != stack_size {
        return Err(invalid(
            "AAPCS64 Jai stack extent disagrees with its locations",
        ));
    }
    Ok(())
}

fn validate_wasm_jai_plan(
    context: Option<TypedAbiLocation>,
    parameters: &[TypedParameter],
    slots: &[AbiOutputSlot],
    stack_size: u32,
) -> Result<(), AbiError> {
    if stack_size != 0 {
        return Err(invalid("wasm Jai plans have no native stack area"));
    }
    let mut next_parameter = 0_u32;
    if let Some(location) = context
        && location != next_wasm_jai_parameter(&mut next_parameter)?
    {
        return Err(invalid("wasm Jai Context is not the first parameter"));
    }
    for parameter in parameters {
        match (&parameter.value.kind, &parameter.transport) {
            (ValueKind::Marker, ParameterTransport::Ignore) => {},
            (ValueKind::Scalar(scalar), ParameterTransport::Direct(direct)) => {
                let count = if *scalar == AbiScalar::Integer(IntegerWidth::W128) {
                    2
                } else {
                    1
                };
                let expected = (0..count)
                    .map(|_| next_wasm_jai_parameter(&mut next_parameter))
                    .collect::<Result<Vec<_>, _>>()?;
                validate_jai_direct_locations(direct, *scalar, &expected)?;
            },
            (ValueKind::Aggregate, ParameterTransport::Direct(direct)) => {
                for piece in direct.pieces() {
                    if piece.location() != next_wasm_jai_parameter(&mut next_parameter)? {
                        return Err(invalid("wasm Jai snapshot lane is out of order"));
                    }
                }
            },
            (ValueKind::Aggregate, ParameterTransport::Indirect(indirect)) => {
                if indirect.pointer() != next_wasm_jai_parameter(&mut next_parameter)? {
                    return Err(invalid("wasm Jai indirect parameter is out of order"));
                }
            },
            _ => return Err(invalid("wasm Jai parameter transport is inconsistent")),
        }
    }
    for slot in slots {
        if slot.pointer() != next_wasm_jai_parameter(&mut next_parameter)? {
            return Err(invalid("wasm Jai output slot is out of argument order"));
        }
    }
    Ok(())
}

fn validate_jai_direct_locations(
    direct: &super::coercion::DirectTransport,
    scalar: AbiScalar,
    expected: &[TypedAbiLocation],
) -> Result<(), AbiError> {
    if direct.pieces().len() != expected.len() {
        return Err(invalid("Jai scalar has an invalid number of ABI carriers"));
    }
    if scalar == AbiScalar::Integer(IntegerWidth::W128) {
        for (index, (piece, location)) in direct.pieces().iter().zip(expected).enumerate() {
            let expected_part = if index == 0 {
                super::coercion::CoercionPart::Low
            } else {
                super::coercion::CoercionPart::High
            };
            if piece.part() != expected_part
                || piece.carrier() != AbiScalar::Integer(IntegerWidth::W64)
                || piece.location() != *location
            {
                return Err(invalid("Jai i128 carrier locations are inconsistent"));
            }
        }
    } else if direct.pieces()[0].part() != super::coercion::CoercionPart::Whole
        || direct.pieces()[0].carrier() != scalar
        || direct.pieces()[0].location() != expected[0]
    {
        return Err(invalid("Jai scalar carrier location is inconsistent"));
    }
    Ok(())
}

fn next_wasm_jai_parameter(index: &mut u32) -> Result<TypedAbiLocation, AbiError> {
    let location = TypedAbiLocation::WasmParameter(super::piece::ParameterIndex::new(*index));
    *index = index
        .checked_add(1)
        .ok_or_else(|| invalid("wasm Jai parameter index overflows"))?;
    Ok(location)
}

fn validate_jai_pointer_location(
    location: TypedAbiLocation,
    abi: TargetAbi,
) -> Result<(), AbiError> {
    if !location.is_pointer_input() {
        return Err(invalid("Jai indirect value has no pointer input location"));
    }
    match location {
        TypedAbiLocation::Register(
            AbiPhysicalRegister::SysVGpr(_)
            | AbiPhysicalRegister::Win64Gpr(_)
            | AbiPhysicalRegister::Aarch64X(_),
        )
        | TypedAbiLocation::WasmParameter(_) => validate_target_location(location, abi),
        TypedAbiLocation::Stack(_) => Ok(()),
        TypedAbiLocation::Register(_) | TypedAbiLocation::WasmResult => Err(invalid(
            "Jai indirect value does not use a native general-purpose pointer location",
        )),
    }
}

fn validate_target_location(location: TypedAbiLocation, abi: TargetAbi) -> Result<(), AbiError> {
    let valid = match (abi, location) {
        (
            TargetAbi::SysV,
            TypedAbiLocation::Register(
                AbiPhysicalRegister::SysVGpr(_) | AbiPhysicalRegister::SysVXmm(_),
            ),
        )
        | (
            TargetAbi::Win64,
            TypedAbiLocation::Register(
                AbiPhysicalRegister::Win64Gpr(_) | AbiPhysicalRegister::Win64Xmm(_),
            ),
        )
        | (
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
            TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(_)),
        )
        | (
            TargetAbi::SysV
            | TargetAbi::Win64
            | TargetAbi::Aapcs64
            | TargetAbi::WindowsArm64
            | TargetAbi::DarwinArm64,
            TypedAbiLocation::Stack(_),
        )
        | (TargetAbi::Wasm, TypedAbiLocation::WasmParameter(_)) => true,
        (
            TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
            TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(register)),
        ) => register.index() < 8,
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(invalid("value location does not match its target"))
    }
}

fn validate_c_value(value: TypedValue, target: &TargetSpec) -> Result<(), AbiError> {
    if value.kind == ValueKind::Marker {
        return Err(invalid("C value cannot be a Jai marker"));
    }
    validate_value(value, target)
}

fn validate_value(value: TypedValue, target: &TargetSpec) -> Result<(), AbiError> {
    if value.kind == ValueKind::Marker && value.layout.size() != 0 {
        return Err(invalid("Jai marker must have zero size"));
    }
    if let ValueKind::Scalar(scalar) = value.kind
        && scalar.byte_size(target.pointer_size()) != value.layout.size()
    {
        return Err(invalid("scalar ABI kind disagrees with its source layout"));
    }
    Ok(())
}

fn invalid(message: &str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{PrimitiveType, Type, TypeInterner};

    use super::*;
    use crate::plan::{
        AbiByteRange, AbiPhysicalRegister, AbiPiece, AbiSourceFragment, Alignment, ByteOffset,
        CoercionPart, CoercionPath, CoercionShape, DirectTransport, Extension, IntegerWidth,
        NativeVariadicTail, ParameterTransport, SysVGpr, SysVXmmCount,
    };

    #[test]
    fn x64_c_plan_refuses_duplicate_registers_and_overlapping_stack_inputs() {
        let (mut types, aggregates) = crate::test_support::classifier();
        let ty = types.intern(Type::Primitive(PrimitiveType::U64));
        let target = TargetSpec::linux_x86_64();
        let mut classifier = crate::AbiClassifier::new(&types, &aggregates, target);
        let plan = classifier
            .plan(&crate::AbiSignature::c(&[ty; 7], &[], crate::CResultPolicy::Default).unwrap())
            .unwrap();
        for (index, reason) in [(0, "register assigned"), (6, "overlapping input stack")] {
            let arg = &plan.canonical().parameters()[index];
            let plan = CanonicalAbiPlan::new_c(
                target,
                None,
                ParameterCount::new(2),
                vec![arg.clone(), arg.clone()],
                Vec::new(),
                ReturnTransport::Void,
                VariadicTransport::None,
                16,
            );
            assert!(
                matches!(plan, Err(AbiError::InvalidPlan(message)) if message.contains(reason))
            );
        }
    }

    #[test]
    fn c_header_retains_target_and_fixed_tail_boundary() {
        let target = TargetSpec::linux_x86_64();
        let tail = NativeVariadicTail::new(
            ParameterCount::new(0),
            SysVXmmCount::new(0).unwrap(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let plan = CanonicalAbiPlan::new_c(
            target,
            None,
            ParameterCount::new(0),
            Vec::new(),
            Vec::new(),
            ReturnTransport::Void,
            VariadicTransport::NativeTail(tail),
            0,
        )
        .unwrap();
        assert_eq!(plan.target, target);
        assert_eq!(plan.convention, CallingConvention::C);
        assert_eq!(plan.fixed_parameter_count.get(), 0);

        let win64 = CanonicalAbiPlan::new_c(
            TargetSpec::windows_x86_64(),
            None,
            ParameterCount::new(0),
            Vec::new(),
            Vec::new(),
            ReturnTransport::Void,
            VariadicTransport::None,
            32,
        )
        .unwrap();
        assert_eq!(win64.target.abi(), TargetAbi::Win64);
        assert!(
            CanonicalAbiPlan::new_c(
                target,
                None,
                ParameterCount::new(1),
                Vec::new(),
                Vec::new(),
                ReturnTransport::Void,
                VariadicTransport::None,
                0,
            )
            .is_err()
        );
    }

    #[test]
    fn jai_slots_omit_only_zero_sized_markers() {
        let target = TargetSpec::linux_x86_64();
        let marker = TypedValue {
            ty: TypeId(1),
            layout: ValueLayout::new(0, Alignment::new(1).unwrap()),
            kind: ValueKind::Marker,
        };
        let plan = |value, slots| {
            CanonicalAbiPlan::new_jai(
                target,
                None,
                Vec::new(),
                JaiResults::Slots {
                    returns: vec![value],
                    slots,
                },
                0,
            )
        };
        assert!(plan(marker, Vec::new()).is_ok());
        assert!(
            plan(
                TypedValue {
                    kind: ValueKind::Aggregate,
                    ..marker
                },
                Vec::new()
            )
            .is_err()
        );
        assert!(
            plan(
                TypedValue {
                    layout: ValueLayout::new(1, Alignment::new(1).unwrap()),
                    ..marker
                },
                Vec::new()
            )
            .is_err()
        );
        let pointer =
            TypedAbiLocation::register(target.abi(), RegisterClass::GeneralPurpose, 0).unwrap();
        let slot = AbiOutputSlot::new(marker.ty, marker.layout, pointer).unwrap();
        assert!(plan(marker, vec![slot]).is_err());
        let ignored = TypedParameter {
            value: marker,
            transport: ParameterTransport::Ignore,
        };
        assert!(
            CanonicalAbiPlan::new_c(
                target,
                None,
                ParameterCount::new(1),
                vec![ignored],
                Vec::new(),
                ReturnTransport::Void,
                VariadicTransport::None,
                0
            )
            .is_err()
        );
    }

    #[test]
    fn scalar_value_kind_matches_its_storage_width() {
        let target = TargetSpec::linux_x86_64();
        let scalar = TypedValue {
            ty: TypeId(1),
            layout: ValueLayout::new(4, Alignment::new(4).unwrap()),
            kind: ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W32)),
        };
        assert!(validate_value(scalar, &target).is_ok());
        assert!(
            validate_value(
                TypedValue {
                    kind: ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W64)),
                    ..scalar
                },
                &target,
            )
            .is_err()
        );
        assert!(
            validate_value(
                TypedValue {
                    ty: TypeId(2),
                    layout: ValueLayout::new(12, Alignment::new(4).unwrap()),
                    kind: ValueKind::Aggregate,
                },
                &target,
            )
            .is_ok()
        );
    }

    #[test]
    fn c_variadic_promotion_must_match_the_assigned_tail_type() {
        let mut types = TypeInterner::new();
        let source = types.intern(Type::Primitive(PrimitiveType::U8));
        let wrong_tail_type = types.intern(Type::Primitive(PrimitiveType::U32));
        types.intern(Type::Primitive(PrimitiveType::S32));
        let promotion = crate::c_default_promotion(&types, None, source).unwrap();
        let layout = ValueLayout::new(4, Alignment::new(4).unwrap());
        let scalar = AbiScalar::Integer(IntegerWidth::W32);
        let piece = AbiPiece::new(
            vec![AbiSourceFragment::new(
                AbiByteRange::within(0, 4, layout.size()).unwrap(),
                ByteOffset::new(0),
            )],
            scalar,
            Extension::None,
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap())),
            CoercionPath::root(),
            CoercionPart::Whole,
        )
        .unwrap();
        let parameter = TypedParameter {
            value: TypedValue {
                ty: wrong_tail_type,
                layout,
                kind: ValueKind::Scalar(scalar),
            },
            transport: ParameterTransport::Direct(
                DirectTransport::new(CoercionShape::Scalar(scalar), vec![piece]).unwrap(),
            ),
        };
        let tail = NativeVariadicTail::new(
            ParameterCount::new(0),
            SysVXmmCount::new(0).unwrap(),
            Vec::new(),
            vec![promotion],
        )
        .unwrap();
        assert!(matches!(
            CanonicalAbiPlan::new_c(
                TargetSpec::linux_x86_64(),
                None,
                ParameterCount::new(0),
                vec![parameter],
                Vec::new(),
                ReturnTransport::Void,
                VariadicTransport::NativeTail(tail),
                0,
            ),
            Err(AbiError::InvalidPlan(message))
                if message.contains("promotion type")
        ));
    }

    #[test]
    fn jai_aapcs64_canonical_plan_rejects_skipped_argument_registers() {
        let target = TargetSpec::of(jai_semantic_model::Target::LinuxArm64);
        let layout = ValueLayout::new(8, Alignment::new(8).unwrap());
        let scalar = AbiScalar::Integer(IntegerWidth::W64);
        let piece = AbiPiece::new(
            vec![AbiSourceFragment::new(
                AbiByteRange::within(0, 8, layout.size()).unwrap(),
                ByteOffset::new(0),
            )],
            scalar,
            Extension::None,
            TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(
                super::super::piece::Aarch64X::new(1).unwrap(),
            )),
            CoercionPath::root(),
            CoercionPart::Whole,
        )
        .unwrap();
        let parameter = TypedParameter {
            value: TypedValue {
                ty: TypeId(1),
                layout,
                kind: ValueKind::Scalar(scalar),
            },
            transport: ParameterTransport::Direct(
                DirectTransport::new(CoercionShape::Scalar(scalar), vec![piece]).unwrap(),
            ),
        };
        assert!(
            matches!(
                CanonicalAbiPlan::new_jai(
                    target,
                    None,
                    vec![parameter],
                    JaiResults::Slots { returns: Vec::new(), slots: Vec::new() },
                    0,
                ),
                Err(AbiError::InvalidPlan(message))
                    if message.contains("scalar carrier location")
            ),
            "an AAPCS64 Jai argument cannot skip x0"
        );
    }

    #[test]
    fn snapshot_results_need_one_logical_aggregate_and_a_supported_register_bank() {
        let (mut types, _) = crate::test_support::classifier();
        let word = AbiScalar::Integer(IntegerWidth::W64);
        let lanes = DenseLanes::Two([word, AbiScalar::Float64]);
        let value = TypedValue {
            ty: types.intern(Type::Primitive(PrimitiveType::String)),
            layout: ValueLayout::new(16, Alignment::new(8).unwrap()),
            kind: ValueKind::Aggregate,
        };
        let result = JaiResults::Registers {
            returns: vec![value],
            snapshot: Some(lanes),
        };
        assert!(result.transport(TargetAbi::Wasm).is_err());
        let scalar = TypedValue {
            ty: types.intern(Type::Primitive(PrimitiveType::S64)),
            kind: ValueKind::Scalar(word),
            layout: ValueLayout::new(8, Alignment::new(8).unwrap()),
        };
        assert!(
            JaiResults::Registers {
                returns: vec![scalar],
                snapshot: Some(DenseLanes::One(word))
            }
            .transport(TargetAbi::SysV)
            .is_err()
        );
    }

    #[test]
    fn wasm_jai_canonical_plan_requires_context_at_parameter_zero() {
        let context = TypedAbiLocation::WasmParameter(super::super::piece::ParameterIndex::new(1));
        assert!(
            matches!(
                CanonicalAbiPlan::new_jai(
                    TargetSpec::of(jai_semantic_model::Target::Wasm64),
                    Some(context),
                    Vec::new(),
                    JaiResults::Slots { returns: Vec::new(), slots: Vec::new() },
                    0,
                ),
                Err(AbiError::InvalidPlan(message))
                    if message.contains("Context is not the first parameter")
            ),
            "wasm64 Jai Context must occupy parameter zero"
        );
    }
}
