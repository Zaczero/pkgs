//! Target data layout and a cache of completed physical shapes. Layout input
//! has already been resolved by semantic checking; this module never schedules it.

use std::sync::OnceLock;

use jai_core::ChunkedOnceTable;
use smallvec::SmallVec;

use crate::{LayoutId, TypeId, TypeView};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TargetOs {
    Linux,
    Windows,
    Macos,
    Wasm,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TargetArch {
    X86_64,
    Aarch64,
    Wasm64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CallingConv {
    SysV,
    Aapcs64,
    Win64,
    WindowsArm64,
    DarwinArm64,
    Wasm,
}

/// Normalized target facts, in bytes. Fixed-width numeric types ignore the
/// default `int_size` and `float_size`, which describe Jai's unsized aliases.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TargetLayoutSpec {
    pub pointer_size: u64,
    pub pointer_align: u64,
    pub int_size: u64,
    pub float_size: u64,
    pub os: TargetOs,
    pub arch: TargetArch,
    pub calling_conv: CallingConv,
}

impl TargetLayoutSpec {
    pub const fn linux_x86_64() -> Self {
        Self {
            pointer_size: 8,
            pointer_align: 8,
            int_size: 8,
            float_size: 4,
            os: TargetOs::Linux,
            arch: TargetArch::X86_64,
            calling_conv: CallingConv::SysV,
        }
    }

    pub const fn linux_aarch64() -> Self {
        Self {
            arch: TargetArch::Aarch64,
            calling_conv: CallingConv::Aapcs64,
            ..Self::linux_x86_64()
        }
    }

    pub const fn wasm64() -> Self {
        Self {
            os: TargetOs::Wasm,
            arch: TargetArch::Wasm64,
            calling_conv: CallingConv::Wasm,
            ..Self::linux_x86_64()
        }
    }

    pub const fn windows_x86_64() -> Self {
        Self {
            os: TargetOs::Windows,
            calling_conv: CallingConv::Win64,
            ..Self::linux_x86_64()
        }
    }

    /// Compute leaves and compiler-owned descriptors. `None` means layout
    /// requires the shape of another type or the completed nominal declaration.
    pub fn intrinsic_layout(self, ty: TypeView) -> Result<Option<StructLayout>, LayoutError> {
        use TypeView as T;
        let count = FieldLayoutInput::new(self.int_size, self.int_size);
        let pointer = FieldLayoutInput::new(self.pointer_size, self.pointer_align);
        let layout = match ty {
            T::Void => FieldLayoutInput::new(0, 1).plain()?,
            T::Bool => FieldLayoutInput::new(1, 1).plain()?,
            T::Int {
                bits: 8 | 16 | 32 | 64 | 128,
                ..
            }
            | T::Float { bits: 32 | 64 } => {
                let size = u64::from(match ty {
                    T::Int { bits, .. } | T::Float { bits } => bits,
                    _ => unreachable!(),
                }) / 8;
                FieldLayoutInput::new(size, size).plain()?
            },
            T::Pointer { .. } | T::Procedure(_) | T::Type | T::Code | T::CodeNode => {
                pointer.plain()?
            },
            // Jai's descriptors store {count, data}; a dynamic array adds
            // allocated count and the two-word Allocator (proc and data).
            T::String | T::Slice { .. } => StructLayout::structure(&[count, pointer])?,
            T::DynArray { .. } => {
                let allocator = StructLayout::structure(&[pointer, pointer])?;
                StructLayout::structure(&[count, pointer, count, allocator.as_field()])?
            },
            T::Any => StructLayout::structure(&[pointer, pointer])?,
            T::FixedArray { .. } | T::Nominal(_) | T::Variant { .. } | T::SimdVector { .. } => {
                return Ok(None);
            },
            T::Error
            | T::TemplateDefault
            | T::UntypedInt
            | T::UntypedFloat
            | T::Null
            | T::ProcedureTemplate { .. }
            | T::PolymorphicVar(_)
            | T::TypePack(_)
            | T::ValueParameter { .. }
            | T::TemplateBinder { .. }
            | T::TemplateMember { .. }
            | T::MemberType { .. }
            | T::PolyFixedArray { .. }
            | T::PolyApplication { .. }
            | T::Int { .. }
            | T::Float { .. } => return Err(LayoutError::NoStorage),
        };
        Ok(Some(layout))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LayoutError {
    #[error("invalid byte alignment {0}; expected a nonzero power of two")]
    InvalidAlignment(u64),
    #[error("layout size or field offset exceeds u64")]
    Overflow,
    #[error("overlay ends at byte {end}, beyond the record's {size} bytes of storage")]
    OverlayOutOfBounds { end: u64, size: u64 },
    #[error("type has no concrete storage layout")]
    NoStorage,
    #[error("type {0:?} was not issued in this pool")]
    UnknownType(TypeId),
    #[error("nominal layout for {0:?} has not been published")]
    NotReady(TypeId),
    #[error("nominal layout must be published for a nominal type, not {0:?}")]
    NotNominal(TypeId),
    #[error("layout size or field offsets do not describe an aligned object")]
    InvalidShape,
    #[error("layout for {0:?} conflicts with its existing published shape")]
    ConflictingLayout(TypeId),
}

/// A field's complete byte size (including its own tail padding) and alignment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldLayoutInput {
    pub size: u64,
    pub align: u64,
}

impl FieldLayoutInput {
    pub const fn new(size: u64, align: u64) -> Self {
        Self { size, align }
    }

    fn plain(self) -> Result<StructLayout, LayoutError> {
        Ok(StructLayout {
            size: align_up(self.size, self.align)?,
            align: self.align,
            field_offsets: SmallVec::new(),
        })
    }
}

/// Physical size, alignment and field offsets in bytes. Offsets follow input
/// field order; arrays and scalar layouts have no stored offset list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StructLayout {
    pub size: u64,
    pub align: u64,
    pub field_offsets: SmallVec<[u64; 4]>,
}

impl StructLayout {
    pub const fn as_field(&self) -> FieldLayoutInput {
        FieldLayoutInput::new(self.size, self.align)
    }

    pub fn structure(fields: &[FieldLayoutInput]) -> Result<Self, LayoutError> {
        let mut size = 0;
        let mut align = 1;
        let mut field_offsets = SmallVec::with_capacity(fields.len());
        for field in fields {
            let start = align_up(size, field.align)?;
            field_offsets.push(start);
            size = start.checked_add(field.size).ok_or(LayoutError::Overflow)?;
            align = align.max(field.align);
        }
        Ok(Self {
            size: align_up(size, align)?,
            align,
            field_offsets,
        })
    }

    pub fn union(fields: &[FieldLayoutInput]) -> Result<Self, LayoutError> {
        let mut size = 0;
        let mut align = 1;
        for field in fields {
            validate_align(field.align)?;
            size = size.max(field.size);
            align = align.max(field.align);
        }
        let mut field_offsets = SmallVec::new();
        field_offsets.resize(fields.len(), 0);
        Ok(Self {
            size: align_up(size, align)?,
            align,
            field_offsets,
        })
    }

    pub fn enumeration(representation: FieldLayoutInput) -> Result<Self, LayoutError> {
        representation.plain()
    }

    pub fn array(element: FieldLayoutInput, count: u64) -> Result<Self, LayoutError> {
        let stride = align_up(element.size, element.align)?;
        let size = stride.checked_mul(count).ok_or(LayoutError::Overflow)?;
        Ok(Self {
            size,
            align: element.align,
            field_offsets: SmallVec::new(),
        })
    }

    pub(crate) fn vector(element: FieldLayoutInput, lanes: u32) -> Result<Self, LayoutError> {
        if lanes == 0 || element.size == 0 {
            return Err(LayoutError::NoStorage);
        }
        let payload = Self::array(element, u64::from(lanes))?.size;
        let align = payload
            .checked_next_power_of_two()
            .ok_or(LayoutError::Overflow)?;
        FieldLayoutInput::new(payload, align).plain()
    }

    pub(crate) fn validate(&self) -> Result<(), LayoutError> {
        validate_align(self.align)?;
        if !self.size.is_multiple_of(self.align)
            || self.field_offsets.iter().any(|offset| *offset > self.size)
        {
            return Err(LayoutError::InvalidShape);
        }
        Ok(())
    }
}

fn validate_align(align: u64) -> Result<(), LayoutError> {
    if align.is_power_of_two() {
        Ok(())
    } else {
        Err(LayoutError::InvalidAlignment(align))
    }
}

/// Round a byte extent up to a nonzero power-of-two alignment.
pub fn align_up(value: u64, align: u64) -> Result<u64, LayoutError> {
    jai_base::checked_align_up(value, align).ok_or_else(|| {
        if align.is_power_of_two() {
            LayoutError::Overflow
        } else {
            LayoutError::InvalidAlignment(align)
        }
    })
}

/// One cache per target. IDs reuse the type's slot in a different type domain;
/// the layout itself is published only on demand. Reads don't take locks.
pub struct LayoutCache {
    reserved: [OnceLock<StructLayout>; TypeId::FIRST_DYNAMIC as usize],
    dynamic: ChunkedOnceTable<StructLayout>,
}

impl Default for LayoutCache {
    fn default() -> Self {
        Self {
            reserved: [const { OnceLock::new() }; TypeId::FIRST_DYNAMIC as usize],
            dynamic: ChunkedOnceTable::new(),
        }
    }
}

impl LayoutCache {
    pub fn get(&self, id: LayoutId) -> Option<&StructLayout> {
        match id.to_u32().checked_sub(TypeId::FIRST_DYNAMIC) {
            Some(slot) => self.dynamic.get(slot),
            None => self.reserved[id.index()].get(),
        }
    }

    pub fn for_type(&self, ty: TypeId) -> Option<LayoutId> {
        let id = LayoutId::from_u32(ty.to_u32());
        self.get(id).map(|_| id)
    }

    pub(crate) fn publish(
        &self,
        ty: TypeId,
        layout: StructLayout,
    ) -> Result<LayoutId, LayoutError> {
        let id = LayoutId::from_u32(ty.to_u32());
        let result = match ty.to_u32().checked_sub(TypeId::FIRST_DYNAMIC) {
            Some(slot) => self.dynamic.insert(slot, layout),
            None => self.reserved[ty.index()].set(layout),
        };
        match result {
            Ok(()) => Ok(id),
            Err(candidate) if self.get(id) == Some(&candidate) => Ok(id),
            Err(_) => Err(LayoutError::ConflictingLayout(ty)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structure_union_and_array_use_target_padding() {
        let fields = [
            FieldLayoutInput::new(1, 1),
            FieldLayoutInput::new(8, 8),
            FieldLayoutInput::new(2, 2),
        ];
        let structure = StructLayout::structure(&fields).unwrap();
        assert_eq!((structure.size, structure.align), (24, 8));
        assert_eq!(structure.field_offsets.as_slice(), [0, 8, 16]);
        let union = StructLayout::union(&fields).unwrap();
        assert_eq!((union.size, union.align), (8, 8));
        assert_eq!(union.field_offsets.as_slice(), [0, 0, 0]);
        assert_eq!(
            StructLayout::array(structure.as_field(), 2).unwrap().size,
            48
        );
        assert_eq!(
            StructLayout::enumeration(fields[2]).unwrap().as_field(),
            fields[2]
        );
        assert_eq!(
            StructLayout::structure(&[]).unwrap().as_field(),
            FieldLayoutInput::new(0, 1)
        );
        assert_eq!(
            StructLayout::array(fields[1], u64::MAX),
            Err(LayoutError::Overflow)
        );
        assert_eq!(
            StructLayout::structure(&[FieldLayoutInput::new(0, 3)]),
            Err(LayoutError::InvalidAlignment(3))
        );
    }

    #[test]
    fn compiler_owned_descriptors_match_target_abi() {
        for target in [
            TargetLayoutSpec::linux_x86_64(),
            TargetLayoutSpec::linux_aarch64(),
            TargetLayoutSpec::wasm64(),
            TargetLayoutSpec::windows_x86_64(),
        ] {
            let string = target.intrinsic_layout(TypeView::String).unwrap().unwrap();
            assert_eq!(string.field_offsets.as_slice(), [0, 8]);
            assert_eq!(string.size, 16);
            let any = target.intrinsic_layout(TypeView::Any).unwrap().unwrap();
            assert_eq!(any.field_offsets.as_slice(), [0, 8]);
            assert_eq!(any.size, 16);
            let dynamic = target
                .intrinsic_layout(TypeView::DynArray { elem: TypeId::U8 })
                .unwrap()
                .unwrap();
            assert_eq!(dynamic.field_offsets.as_slice(), [0, 8, 16, 24]);
            assert_eq!(dynamic.size, 40);
        }
    }
}
