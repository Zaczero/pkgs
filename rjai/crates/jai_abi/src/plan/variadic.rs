use std::collections::BTreeSet;

use jai_semantic_model::TypeId;

use super::piece::{
    AbiByteRange, AbiScalar, Alignment, Extension, ParameterIndex, TypedAbiLocation, ValueLayout,
};
use crate::{AbiError, CDefaultPromotion};

fn invalid(message: &'static str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ParameterCount(u32);

impl ParameterCount {
    pub const fn new(count: u32) -> Self {
        Self(count)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SysVXmmCount(u8);

impl SysVXmmCount {
    pub fn new(count: u8) -> Result<Self, AbiError> {
        if count > super::SysVXmm::COUNT {
            return Err(invalid(
                "variadic vector register count exceeds the SysV limit",
            ));
        }
        Ok(Self(count))
    }

    pub const fn get(self) -> u8 {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeVariadicTail {
    fixed_parameter_count: ParameterCount,
    vector_register_count: SysVXmmCount,
    win64_float_mirrors: Vec<ParameterIndex>,
    promotions: Vec<CDefaultPromotion>,
}

impl NativeVariadicTail {
    /// Creates native variadic metadata and one promotion record per tail actual.
    pub fn new(
        fixed_parameter_count: ParameterCount,
        vector_register_count: SysVXmmCount,
        win64_float_mirrors: Vec<ParameterIndex>,
        promotions: Vec<CDefaultPromotion>,
    ) -> Result<Self, AbiError> {
        let mut mirrors = BTreeSet::new();
        if win64_float_mirrors.iter().any(|index| {
            index.index() >= u32::from(super::WIN64_ARGUMENT_POSITIONS) || !mirrors.insert(*index)
        }) {
            return Err(invalid(
                "Win64 variadic float mirrors are invalid or duplicated",
            ));
        }
        Ok(Self {
            fixed_parameter_count,
            vector_register_count,
            win64_float_mirrors,
            promotions,
        })
    }

    pub const fn fixed_parameter_count(&self) -> ParameterCount {
        self.fixed_parameter_count
    }

    pub const fn vector_register_count(&self) -> SysVXmmCount {
        self.vector_register_count
    }

    pub fn win64_float_mirrors(&self) -> &[ParameterIndex] {
        &self.win64_float_mirrors
    }

    /// The tail actuals' source types, promoted types, and selected conversions.
    pub fn promotions(&self) -> &[CDefaultPromotion] {
        &self.promotions
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VariadicBufferEntryKind {
    /// An empty aggregate actual has no byte representation in the buffer.
    Ignored,
    Scalar {
        scalar: AbiScalar,
        extension: Extension,
    },
    /// Aggregate variadic actuals use a pointer to a caller-owned copy.
    AggregatePointer {
        pointee: TypeId,
        layout: ValueLayout,
        copy_alignment: Alignment,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VariadicBufferEntry {
    promotion: CDefaultPromotion,
    representation: Option<AbiByteRange>,
    alignment: Alignment,
    kind: VariadicBufferEntryKind,
}

impl VariadicBufferEntry {
    pub fn new(
        promotion: CDefaultPromotion,
        representation: Option<AbiByteRange>,
        alignment: Alignment,
        kind: VariadicBufferEntryKind,
    ) -> Result<Self, AbiError> {
        match (&kind, representation) {
            (VariadicBufferEntryKind::Ignored, None) if alignment.get() == 1 => {},
            (VariadicBufferEntryKind::Scalar { scalar, extension }, Some(representation)) => {
                if !representation
                    .offset()
                    .get()
                    .is_multiple_of(alignment.get())
                {
                    return Err(invalid("variadic buffer entry is misaligned"));
                }
                if representation.size().get() != scalar.byte_size(8) {
                    return Err(invalid(
                        "variadic scalar representation has the wrong byte width",
                    ));
                }
                if !matches!(extension, Extension::None) && !matches!(scalar, AbiScalar::Integer(_))
                {
                    return Err(invalid("only integer variadic scalars can be extended"));
                }
            },
            (
                VariadicBufferEntryKind::AggregatePointer {
                    layout,
                    copy_alignment,
                    ..
                },
                Some(representation),
            ) => {
                if !representation
                    .offset()
                    .get()
                    .is_multiple_of(alignment.get())
                {
                    return Err(invalid("variadic buffer entry is misaligned"));
                }
                if representation.size().get() != 8
                    || alignment.get() != 8
                    || copy_alignment.get() < layout.alignment().get()
                {
                    return Err(invalid(
                        "variadic aggregate pointer does not satisfy its copy layout",
                    ));
                }
            },
            _ => {
                return Err(invalid(
                    "variadic buffer entry kind disagrees with its byte representation",
                ));
            },
        }
        Ok(Self {
            promotion,
            representation,
            alignment,
            kind,
        })
    }

    pub const fn source_type(&self) -> TypeId {
        self.promotion.source_type()
    }

    pub const fn promoted_type(&self) -> TypeId {
        self.promotion.promoted_type()
    }

    pub const fn promotion(&self) -> CDefaultPromotion {
        self.promotion
    }

    pub const fn representation(&self) -> Option<AbiByteRange> {
        self.representation
    }

    pub const fn alignment(&self) -> Alignment {
        self.alignment
    }

    pub fn kind(&self) -> &VariadicBufferEntryKind {
        &self.kind
    }
}

/// Wasm64 variadic calls pass promoted tail entries in a caller-owned buffer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VariadicBuffer {
    entries: Vec<VariadicBufferEntry>,
    layout: ValueLayout,
    pointer: TypedAbiLocation,
}

impl VariadicBuffer {
    pub fn new(
        entries: Vec<VariadicBufferEntry>,
        layout: ValueLayout,
        pointer: TypedAbiLocation,
    ) -> Result<Self, AbiError> {
        if !matches!(pointer, TypedAbiLocation::WasmParameter(_)) {
            return Err(invalid(
                "variadic buffer requires a wasm parameter pointer location",
            ));
        }
        if entries.iter().any(|entry| entry.representation().is_some()) != (layout.size() != 0) {
            return Err(invalid(
                "empty variadic tail must not reserve backing storage",
            ));
        }
        let mut end = 0_u64;
        let mut maximum_alignment = 1_u64;
        for entry in &entries {
            let Some(range) = entry.representation() else {
                if !matches!(entry.kind(), VariadicBufferEntryKind::Ignored) {
                    return Err(invalid(
                        "stored variadic buffer entry has no representation range",
                    ));
                }
                continue;
            };
            if matches!(entry.kind(), VariadicBufferEntryKind::Ignored) {
                return Err(invalid(
                    "ignored variadic buffer entry cannot reserve byte storage",
                ));
            }
            let start = range.offset().get();
            let aligned = end
                .checked_next_multiple_of(entry.alignment().get())
                .ok_or_else(|| invalid("variadic buffer layout overflows"))?;
            let range_end = range.end();
            if start != aligned
                || range_end > layout.size()
                || entry.alignment().get() > layout.alignment().get()
            {
                return Err(invalid(
                    "variadic buffer entries are misordered, misaligned, or exceed their storage",
                ));
            }
            end = range_end;
            maximum_alignment = maximum_alignment.max(entry.alignment().get());
        }
        if end != layout.size() || maximum_alignment != layout.alignment().get() {
            return Err(invalid("variadic buffer layout disagrees with its entries"));
        }
        Ok(Self {
            entries,
            layout,
            pointer,
        })
    }

    pub fn entries(&self) -> &[VariadicBufferEntry] {
        &self.entries
    }

    pub const fn layout(&self) -> ValueLayout {
        self.layout
    }

    pub const fn pointer(&self) -> TypedAbiLocation {
        self.pointer
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VariadicTransport {
    None,
    NativeTail(NativeVariadicTail),
    WasmBuffer(VariadicBuffer),
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{PrimitiveType, Type, TypeInterner};

    use super::*;
    use crate::plan::piece::{AbiPhysicalRegister, SysVGpr};

    fn alignment(value: u64) -> Alignment {
        Alignment::new(value).unwrap()
    }

    fn wasm_buffer_pointer() -> TypedAbiLocation {
        TypedAbiLocation::WasmParameter(ParameterIndex::new(1))
    }

    fn promotion(types: &TypeInterner, ty: TypeId) -> CDefaultPromotion {
        crate::c_default_promotion(types, None, ty).unwrap()
    }

    #[test]
    fn native_tail_retains_fixed_boundary_and_target_register_metadata() {
        let tail = NativeVariadicTail::new(
            ParameterCount::new(0),
            SysVXmmCount::new(8).unwrap(),
            vec![ParameterIndex::new(0), ParameterIndex::new(2)],
            Vec::new(),
        )
        .unwrap();
        assert_eq!(tail.fixed_parameter_count().get(), 0);
        assert_eq!(tail.vector_register_count().get(), 8);
        assert_eq!(tail.win64_float_mirrors().len(), 2);
        assert!(SysVXmmCount::new(9).is_err());
        assert!(
            NativeVariadicTail::new(
                ParameterCount::new(2),
                SysVXmmCount::new(0).unwrap(),
                vec![ParameterIndex::new(0); 2],
                Vec::new(),
            )
            .is_err()
        );
        assert!(
            NativeVariadicTail::new(
                ParameterCount::new(2),
                SysVXmmCount::new(0).unwrap(),
                vec![ParameterIndex::new(4)],
                Vec::new(),
            )
            .is_err()
        );
    }

    #[test]
    fn wasm_buffer_checks_scalar_and_aggregate_entries_and_empty_tail() {
        let mut types = TypeInterner::new();
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let any_ty = types.intern(Type::Primitive(PrimitiveType::Any));
        let ignored = VariadicBufferEntry::new(
            promotion(&types, any_ty),
            None,
            alignment(1),
            VariadicBufferEntryKind::Ignored,
        )
        .unwrap();
        let scalar = VariadicBufferEntry::new(
            promotion(&types, f64_ty),
            Some(AbiByteRange::within(0, 8, 8).unwrap()),
            alignment(8),
            VariadicBufferEntryKind::Scalar {
                scalar: AbiScalar::Float64,
                extension: Extension::None,
            },
        )
        .unwrap();
        let buffer = VariadicBuffer::new(
            vec![ignored, scalar],
            ValueLayout::new(8, alignment(8)),
            wasm_buffer_pointer(),
        )
        .unwrap();
        assert_eq!(buffer.entries().len(), 2);
        assert_eq!(buffer.entries()[0].representation(), None);
        assert_eq!(
            buffer.entries()[1].representation(),
            Some(AbiByteRange::within(0, 8, 8).unwrap())
        );

        let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
        let aggregate_ty = types.intern(Type::FixedArray {
            element: u8_ty,
            length: 12,
        });
        let aggregate = VariadicBufferEntry::new(
            promotion(&types, aggregate_ty),
            Some(AbiByteRange::within(0, 8, 8).unwrap()),
            alignment(8),
            VariadicBufferEntryKind::AggregatePointer {
                pointee: aggregate_ty,
                layout: ValueLayout::new(12, alignment(4)),
                copy_alignment: alignment(8),
            },
        )
        .unwrap();
        assert!(
            VariadicBuffer::new(
                vec![aggregate],
                ValueLayout::new(8, alignment(8)),
                wasm_buffer_pointer(),
            )
            .is_ok()
        );
        assert!(
            VariadicBuffer::new(
                vec![],
                ValueLayout::new(8, alignment(8)),
                wasm_buffer_pointer(),
            )
            .is_err()
        );
        assert!(
            VariadicBuffer::new(
                vec![],
                ValueLayout::new(0, alignment(1)),
                wasm_buffer_pointer(),
            )
            .is_ok()
        );
        assert!(
            VariadicBuffer::new(
                vec![],
                ValueLayout::new(0, alignment(1)),
                TypedAbiLocation::WasmResult,
            )
            .is_err()
        );
    }

    #[test]
    fn wasm_buffer_rejects_overlapping_entries_and_wrong_scalar_width() {
        let mut types = TypeInterner::new();
        let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
        let promotion = promotion(&types, f64_ty);
        let first = VariadicBufferEntry::new(
            promotion,
            Some(AbiByteRange::within(0, 8, 12).unwrap()),
            alignment(8),
            VariadicBufferEntryKind::Scalar {
                scalar: AbiScalar::Float64,
                extension: Extension::None,
            },
        )
        .unwrap();
        let second = VariadicBufferEntry::new(
            promotion,
            Some(AbiByteRange::within(4, 8, 12).unwrap()),
            alignment(4),
            VariadicBufferEntryKind::Scalar {
                scalar: AbiScalar::Float64,
                extension: Extension::None,
            },
        )
        .unwrap();
        assert!(
            VariadicBuffer::new(
                vec![first, second],
                ValueLayout::new(12, alignment(8)),
                wasm_buffer_pointer(),
            )
            .is_err()
        );
        assert!(
            VariadicBufferEntry::new(
                promotion,
                Some(AbiByteRange::within(0, 4, 4).unwrap()),
                alignment(4),
                VariadicBufferEntryKind::Scalar {
                    scalar: AbiScalar::Float64,
                    extension: Extension::None,
                },
            )
            .is_err()
        );
    }

    #[test]
    fn variadic_buffer_pointer_is_a_wasm_parameter() {
        assert!(
            VariadicBuffer::new(
                vec![],
                ValueLayout::new(0, alignment(1)),
                TypedAbiLocation::WasmParameter(ParameterIndex::new(3)),
            )
            .is_ok()
        );
        assert!(
            VariadicBuffer::new(
                vec![],
                ValueLayout::new(0, alignment(1)),
                TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(SysVGpr::new(0).unwrap())),
            )
            .is_err()
        );
    }
}
