use std::num::{NonZeroU32, NonZeroU64};

use jai_semantic_model::TargetAbi;

use super::coercion::{CoercionPart, CoercionPath};
use crate::AbiError;

fn invalid(message: &'static str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IntegerWidth {
    /// One-bit boolean carrier (as distinct from byte storage).
    W1,
    W8,
    W16,
    W24,
    W32,
    W40,
    W48,
    W56,
    W64,
    W128,
}

impl IntegerWidth {
    pub const fn from_bits(bits: u16) -> Option<Self> {
        match bits {
            1 => Some(Self::W1),
            8 => Some(Self::W8),
            16 => Some(Self::W16),
            24 => Some(Self::W24),
            32 => Some(Self::W32),
            40 => Some(Self::W40),
            48 => Some(Self::W48),
            56 => Some(Self::W56),
            64 => Some(Self::W64),
            128 => Some(Self::W128),
            _ => None,
        }
    }

    pub const fn bits(self) -> u16 {
        match self {
            Self::W1 => 1,
            Self::W8 => 8,
            Self::W16 => 16,
            Self::W24 => 24,
            Self::W32 => 32,
            Self::W40 => 40,
            Self::W48 => 48,
            Self::W56 => 56,
            Self::W64 => 64,
            Self::W128 => 128,
        }
    }

    pub const fn bytes(self) -> u64 {
        (self.bits() as u64).div_ceil(8)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AbiScalar {
    Integer(IntegerWidth),
    Float32,
    Float64,
    Pointer,
}

impl AbiScalar {
    pub const fn register_class(self) -> RegisterClass {
        match self {
            Self::Integer(_) | Self::Pointer => RegisterClass::GeneralPurpose,
            Self::Float32 | Self::Float64 => RegisterClass::FloatingPoint,
        }
    }

    pub const fn byte_size(self, pointer_size: u64) -> u64 {
        match self {
            Self::Integer(width) => width.bytes(),
            Self::Float32 => 4,
            Self::Float64 => 8,
            Self::Pointer => pointer_size,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RegisterClass {
    GeneralPurpose,
    FloatingPoint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Extension {
    None,
    Sign,
    Zero,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Count(NonZeroU32);

impl Count {
    pub fn new(value: u32) -> Result<Self, AbiError> {
        NonZeroU32::new(value)
            .map(Self)
            .ok_or_else(|| invalid("ABI array or shape count must be nonzero"))
    }

    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteOffset(u64);

impl ByteOffset {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(NonZeroU64);

impl ByteSize {
    pub fn new(value: u64) -> Result<Self, AbiError> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or_else(|| invalid("ABI byte range must have nonzero size"))
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Alignment(NonZeroU64);

impl Alignment {
    pub fn new(value: u64) -> Result<Self, AbiError> {
        match NonZeroU64::new(value) {
            Some(value) if value.is_power_of_two() => Ok(Self(value)),
            _ => Err(invalid("ABI alignment must be a nonzero power of two")),
        }
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueLayout {
    size: u64,
    alignment: Alignment,
}

impl ValueLayout {
    pub const fn new(size: u64, alignment: Alignment) -> Self {
        Self { size, alignment }
    }

    pub const fn size(self) -> u64 {
        self.size
    }

    pub const fn alignment(self) -> Alignment {
        self.alignment
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AbiByteRange {
    offset: ByteOffset,
    size: ByteSize,
}

impl AbiByteRange {
    pub fn within(offset: u64, size: u64, storage_size: u64) -> Result<Self, AbiError> {
        let size = ByteSize::new(size)?;
        let end = offset
            .checked_add(size.get())
            .ok_or_else(|| invalid("ABI byte range overflows"))?;
        if end > storage_size {
            return Err(invalid("ABI byte range exceeds its source storage"));
        }
        Ok(Self {
            offset: ByteOffset::new(offset),
            size,
        })
    }

    pub const fn offset(self) -> ByteOffset {
        self.offset
    }

    pub const fn size(self) -> ByteSize {
        self.size
    }

    pub const fn end(self) -> u64 {
        self.offset.get() + self.size.get()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AbiSourceFragment {
    source: AbiByteRange,
    carrier_offset: ByteOffset,
}

impl AbiSourceFragment {
    pub const fn new(source: AbiByteRange, carrier_offset: ByteOffset) -> Self {
        Self {
            source,
            carrier_offset,
        }
    }

    pub const fn source(self) -> AbiByteRange {
        self.source
    }

    pub const fn carrier_offset(self) -> ByteOffset {
        self.carrier_offset
    }
}

pub(crate) const WIN64_ARGUMENT_POSITIONS: u8 = 4;
pub(crate) const WIN64_SLOT_BYTES: u32 = 8;
pub(crate) const WIN64_SHADOW_BYTES: u32 = WIN64_ARGUMENT_POSITIONS as u32 * WIN64_SLOT_BYTES;

macro_rules! register_index {
    ($name:ident, $count:expr, $bank:literal) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(u8);

        impl $name {
            pub(crate) const COUNT: u8 = $count;

            pub fn new(index: u8) -> Result<Self, AbiError> {
                if index >= Self::COUNT {
                    return Err(invalid(concat!($bank, " register index is out of range")));
                }
                Ok(Self(index))
            }

            pub const fn index(self) -> u8 {
                self.0
            }
        }
    };
}

register_index!(SysVGpr, 6, "SysV general-purpose");
register_index!(SysVXmm, 8, "SysV floating-point");
register_index!(Win64Gpr, WIN64_ARGUMENT_POSITIONS, "Win64 general-purpose");
register_index!(Win64Xmm, WIN64_ARGUMENT_POSITIONS, "Win64 floating-point");
register_index!(Aarch64X, 9, "AArch64 X");
register_index!(Aarch64V, 8, "AArch64 V");

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AbiPhysicalRegister {
    SysVGpr(SysVGpr),
    SysVXmm(SysVXmm),
    Win64Gpr(Win64Gpr),
    Win64Xmm(Win64Xmm),
    Aarch64X(Aarch64X),
    Aarch64V(Aarch64V),
}

impl AbiPhysicalRegister {
    pub const fn class(self) -> RegisterClass {
        match self {
            Self::SysVGpr(_) | Self::Win64Gpr(_) | Self::Aarch64X(_) => {
                RegisterClass::GeneralPurpose
            },
            Self::SysVXmm(_) | Self::Win64Xmm(_) | Self::Aarch64V(_) => {
                RegisterClass::FloatingPoint
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ParameterIndex(u32);

impl ParameterIndex {
    pub const fn new(index: u32) -> Self {
        Self(index)
    }

    pub const fn index(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypedStackSlot {
    offset: ByteOffset,
    size: ByteSize,
    alignment: Alignment,
}

impl TypedStackSlot {
    pub fn new(offset: u64, size: u64, alignment: u64) -> Result<Self, AbiError> {
        let size = ByteSize::new(size)?;
        let alignment = Alignment::new(alignment)?;
        offset
            .checked_add(size.get())
            .ok_or_else(|| invalid("ABI stack slot overflows"))?;
        if !offset.is_multiple_of(alignment.get()) {
            return Err(invalid("ABI stack slot is misaligned"));
        }
        Ok(Self {
            offset: ByteOffset::new(offset),
            size,
            alignment,
        })
    }

    pub const fn offset(self) -> ByteOffset {
        self.offset
    }

    pub const fn size(self) -> ByteSize {
        self.size
    }

    pub const fn alignment(self) -> Alignment {
        self.alignment
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypedAbiLocation {
    Register(AbiPhysicalRegister),
    Stack(TypedStackSlot),
    WasmParameter(ParameterIndex),
    WasmResult,
}

impl TypedAbiLocation {
    pub(crate) fn register(
        abi: TargetAbi,
        class: RegisterClass,
        index: u32,
    ) -> Result<TypedAbiLocation, AbiError> {
        use RegisterClass::{FloatingPoint, GeneralPurpose};
        let index = u8::try_from(index).map_err(|_| invalid("Jai register index overflows"))?;
        let register = match (abi, class) {
            (TargetAbi::SysV, GeneralPurpose) => AbiPhysicalRegister::SysVGpr(SysVGpr::new(index)?),
            (TargetAbi::SysV, FloatingPoint) => AbiPhysicalRegister::SysVXmm(SysVXmm::new(index)?),
            (TargetAbi::Win64, GeneralPurpose) => {
                AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(index)?)
            },
            (TargetAbi::Win64, FloatingPoint) => {
                AbiPhysicalRegister::Win64Xmm(Win64Xmm::new(index)?)
            },
            (
                TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
                GeneralPurpose,
            ) => AbiPhysicalRegister::Aarch64X(Aarch64X::new(index)?),
            (
                TargetAbi::Aapcs64 | TargetAbi::WindowsArm64 | TargetAbi::DarwinArm64,
                FloatingPoint,
            ) => AbiPhysicalRegister::Aarch64V(Aarch64V::new(index)?),
            (TargetAbi::Wasm, _) => return Err(invalid("wasm has no physical register bank")),
        };
        Ok(TypedAbiLocation::Register(register))
    }

    pub const fn is_pointer_input(self) -> bool {
        match self {
            Self::Register(register) => {
                matches!(register.class(), RegisterClass::GeneralPurpose)
            },
            Self::Stack(slot) => slot.size().get() == 8 && slot.alignment().get() >= 8,
            Self::WasmParameter(_) => true,
            Self::WasmResult => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbiPiece {
    source_fragments: Vec<AbiSourceFragment>,
    zero_filled: bool,
    carrier: AbiScalar,
    extension: Extension,
    location: TypedAbiLocation,
    path: CoercionPath,
    part: CoercionPart,
}

impl AbiPiece {
    /// LLVM keeps the scalar FP type, but the Windows ARM64 variadic PCS
    /// transports its bits in the integer bank, even for named arguments.
    pub(crate) fn windows_arm64_variadic_float(
        carrier: AbiScalar,
        register: Aarch64X,
    ) -> Result<Self, AbiError> {
        if carrier.register_class() != RegisterClass::FloatingPoint || register.index() >= 8 {
            return Err(invalid("expected a Windows ARM64 variadic float in x0-x7"));
        }
        let size = carrier.byte_size(8);
        let source = AbiByteRange::within(0, size, size)?;
        Ok(Self {
            source_fragments: vec![AbiSourceFragment::new(source, source.offset())],
            zero_filled: false,
            carrier,
            extension: Extension::None,
            location: TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(register)),
            path: CoercionPath::root(),
            part: CoercionPart::Whole,
        })
    }

    /// Clang's Win64 C extension returns one complete integer in XMM0.
    /// Keep the register-bank exception local: ordinary integer pieces still
    /// require general-purpose registers, including the two Jai i128 halves.
    pub(crate) fn win64_i128_result(layout: ValueLayout) -> Result<Self, AbiError> {
        let source = AbiByteRange::within(0, IntegerWidth::W128.bytes(), layout.size())?;
        Ok(Self {
            source_fragments: vec![AbiSourceFragment::new(source, source.offset())],
            zero_filled: false,
            carrier: AbiScalar::Integer(IntegerWidth::W128),
            extension: Extension::None,
            location: TypedAbiLocation::Register(AbiPhysicalRegister::Win64Xmm(Win64Xmm::new(0)?)),
            path: CoercionPath::root(),
            part: CoercionPart::Whole,
        })
    }

    pub fn new(
        mut source_fragments: Vec<AbiSourceFragment>,
        carrier: AbiScalar,
        extension: Extension,
        location: TypedAbiLocation,
        path: CoercionPath,
        part: CoercionPart,
    ) -> Result<Self, AbiError> {
        if source_fragments.is_empty() {
            return Err(invalid("ABI piece must map at least one source fragment"));
        }
        if let TypedAbiLocation::Register(register) = location
            && register.class() != carrier.register_class()
        {
            return Err(invalid(
                "ABI piece carrier disagrees with its register bank",
            ));
        }
        source_fragments.sort_by_key(|fragment| fragment.carrier_offset());
        let carrier_size = carrier.byte_size(8);
        let mut previous_carrier_end = 0;
        for (index, fragment) in source_fragments.iter().enumerate() {
            let source = fragment.source();
            let source_start = source.offset().get();
            let source_end = source.end();
            let carrier_start = fragment.carrier_offset().get();
            let carrier_end = carrier_start
                .checked_add(source.size().get())
                .ok_or_else(|| invalid("ABI carrier fragment overflows"))?;
            if carrier_start < previous_carrier_end || carrier_end > carrier_size {
                return Err(invalid(
                    "ABI carrier fragments overlap or exceed their carrier",
                ));
            }
            if source_fragments[..index].iter().any(|previous| {
                let previous = previous.source();
                source_start < previous.end() && previous.offset().get() < source_end
            }) {
                return Err(invalid("ABI source fragments overlap"));
            }
            previous_carrier_end = carrier_end;
        }
        if matches!(extension, Extension::Sign | Extension::Zero) {
            let AbiScalar::Integer(width) = carrier else {
                return Err(invalid("only integer ABI pieces can be extended"));
            };
            let source_size = source_fragments
                .first()
                .map(|fragment| fragment.source().size().get())
                .unwrap_or(0);
            // The target planner owns *which* scalars need extension. For
            // narrow carriers the physical register can be wider than the
            // carrier itself. An i1 bool occupies one byte in source storage.
            let narrow_enough = match width {
                IntegerWidth::W1 => extension == Extension::Zero && source_size == 1,
                IntegerWidth::W8 | IntegerWidth::W16 => source_size <= width.bytes(),
                _ => source_size < width.bytes(),
            };
            if source_fragments.len() != 1
                || source_fragments[0].carrier_offset().get() != 0
                || !narrow_enough
            {
                return Err(invalid(
                    "invalid source width or fragment mapping for ABI integer extension",
                ));
            }
        }
        Ok(Self {
            source_fragments,
            zero_filled: false,
            carrier,
            extension,
            location,
            path,
            part,
        })
    }

    /// Creates a carrier leaf whose bits are zero rather than loaded from source storage.
    pub fn zero_filled(
        carrier: AbiScalar,
        location: TypedAbiLocation,
        path: CoercionPath,
        part: CoercionPart,
    ) -> Result<Self, AbiError> {
        if let TypedAbiLocation::Register(register) = location
            && register.class() != carrier.register_class()
        {
            return Err(invalid(
                "ABI piece carrier disagrees with its register bank",
            ));
        }
        Ok(Self {
            source_fragments: Vec::new(),
            zero_filled: true,
            carrier,
            extension: Extension::None,
            location,
            path,
            part,
        })
    }

    pub fn source_fragments(&self) -> &[AbiSourceFragment] {
        &self.source_fragments
    }

    pub const fn is_zero_filled(&self) -> bool {
        self.zero_filled
    }

    pub const fn carrier(&self) -> AbiScalar {
        self.carrier
    }

    pub const fn extension(&self) -> Extension {
        self.extension
    }

    pub const fn location(&self) -> TypedAbiLocation {
        self.location
    }

    pub fn path(&self) -> &CoercionPath {
        &self.path
    }

    pub const fn part(&self) -> CoercionPart {
        self.part
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_widths_and_register_banks_reject_out_of_range_values() {
        assert_eq!(IntegerWidth::from_bits(1), Some(IntegerWidth::W1));
        assert_eq!(IntegerWidth::W1.bytes(), 1);
        assert_eq!(IntegerWidth::from_bits(128), Some(IntegerWidth::W128));
        assert_eq!(IntegerWidth::from_bits(24), Some(IntegerWidth::W24));
        assert_eq!(IntegerWidth::from_bits(23), None);
        assert!(Count::new(0).is_err());
        assert!(SysVGpr::new(5).is_ok());
        assert!(SysVGpr::new(6).is_err());
        assert!(Aarch64X::new(8).is_ok());
        assert!(Aarch64X::new(9).is_err());
    }

    #[test]
    fn byte_ranges_and_stack_slots_check_extent_and_alignment() {
        assert!(AbiByteRange::within(u64::MAX, 2, u64::MAX).is_err());
        assert!(AbiByteRange::within(7, 2, 8).is_err());
        assert!(TypedStackSlot::new(4, 8, 8).is_err());
        assert!(TypedStackSlot::new(8, 8, 8).is_ok());
        assert!(Alignment::new(3).is_err());
    }

    #[test]
    fn pieces_reject_wrong_carriers_and_noninteger_extensions() {
        let bytes = AbiByteRange::within(0, 4, 8).unwrap();
        let path = CoercionPath::root();
        assert!(
            AbiPiece::new(
                vec![AbiSourceFragment::new(bytes, ByteOffset::new(0))],
                AbiScalar::Integer(IntegerWidth::W32),
                Extension::None,
                TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(SysVXmm::new(0).unwrap())),
                path.clone(),
                CoercionPart::Whole,
            )
            .is_err()
        );
        assert!(
            AbiPiece::new(
                vec![AbiSourceFragment::new(bytes, ByteOffset::new(0))],
                AbiScalar::Float64,
                Extension::Sign,
                TypedAbiLocation::WasmParameter(ParameterIndex::new(0)),
                path,
                CoercionPart::Whole,
            )
            .is_err()
        );
    }

    #[test]
    fn pieces_map_initialized_fragments_without_reading_padding() {
        let low =
            AbiSourceFragment::new(AbiByteRange::within(0, 1, 8).unwrap(), ByteOffset::new(0));
        let high =
            AbiSourceFragment::new(AbiByteRange::within(4, 4, 8).unwrap(), ByteOffset::new(4));
        let piece = AbiPiece::new(
            vec![low, high],
            AbiScalar::Integer(IntegerWidth::W64),
            Extension::None,
            TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap())),
            CoercionPath::root(),
            CoercionPart::Whole,
        )
        .unwrap();
        assert_eq!(
            piece
                .source_fragments()
                .iter()
                .map(|fragment| {
                    (
                        fragment.source().offset().get(),
                        fragment.carrier_offset().get(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![(0, 0), (4, 4)]
        );
        assert!(
            AbiPiece::new(
                vec![
                    AbiSourceFragment::new(
                        AbiByteRange::within(0, 2, 8).unwrap(),
                        ByteOffset::new(0),
                    ),
                    AbiSourceFragment::new(
                        AbiByteRange::within(1, 2, 8).unwrap(),
                        ByteOffset::new(2),
                    ),
                ],
                AbiScalar::Integer(IntegerWidth::W64),
                Extension::None,
                TypedAbiLocation::WasmParameter(ParameterIndex::new(0)),
                CoercionPath::root(),
                CoercionPart::Whole,
            )
            .is_err()
        );
        assert!(
            AbiPiece::new(
                vec![
                    AbiSourceFragment::new(
                        AbiByteRange::within(0, 2, 8).unwrap(),
                        ByteOffset::new(0),
                    ),
                    AbiSourceFragment::new(
                        AbiByteRange::within(4, 2, 8).unwrap(),
                        ByteOffset::new(1),
                    ),
                ],
                AbiScalar::Integer(IntegerWidth::W64),
                Extension::None,
                TypedAbiLocation::WasmParameter(ParameterIndex::new(0)),
                CoercionPath::root(),
                CoercionPart::Whole,
            )
            .is_err()
        );
        assert!(
            AbiPiece::new(
                vec![AbiSourceFragment::new(
                    AbiByteRange::within(0, 2, 8).unwrap(),
                    ByteOffset::new(7),
                )],
                AbiScalar::Integer(IntegerWidth::W64),
                Extension::None,
                TypedAbiLocation::WasmParameter(ParameterIndex::new(0)),
                CoercionPath::root(),
                CoercionPart::Whole,
            )
            .is_err()
        );
    }

    #[test]
    fn word_sized_integer_extension_requires_a_narrower_source_payload() {
        AbiPiece::new(
            vec![AbiSourceFragment::new(
                AbiByteRange::within(0, 1, 1).unwrap(),
                ByteOffset::new(0),
            )],
            AbiScalar::Integer(IntegerWidth::W32),
            Extension::Sign,
            TypedAbiLocation::WasmParameter(ParameterIndex::new(0)),
            CoercionPath::root(),
            CoercionPart::Whole,
        )
        .unwrap();
        assert!(
            AbiPiece::new(
                vec![AbiSourceFragment::new(
                    AbiByteRange::within(0, 4, 4).unwrap(),
                    ByteOffset::new(0),
                )],
                AbiScalar::Integer(IntegerWidth::W32),
                Extension::Sign,
                TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap(),)),
                CoercionPath::root(),
                CoercionPart::Whole,
            )
            .is_err()
        );
    }
}
