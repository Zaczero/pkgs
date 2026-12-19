//! How a value's bytes are held: frame slots, kinds and integer widths.

use jai_semantic_model::{AggregateKind, PrimitiveType, Type, TypeId};

use crate::machine::{Fault, Image, Machine};

/// Byte offset of a value in its frame's slot area; always a multiple of 8.
pub(in crate::machine) type Slot = u32;

/// How a value's bytes are interpreted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::machine) enum Kind {
    Int(Width),
    Bool,
    F32,
    F64,
    Pointer,
    /// Any other value: its layout bytes, copied as they are.
    Bytes(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::machine) struct Width {
    pub(in crate::machine) bits: u16,
    pub(in crate::machine) signed: bool,
}

impl Width {
    pub(in crate::machine) fn repr(self) -> jai_base::scalar::IntRepr {
        jai_base::scalar::IntRepr::new(
            jai_base::scalar::IntWidth::from_bits(u32::from(self.bits))
                .expect("decoded integer width"),
            self.signed,
        )
    }
}

impl Kind {
    /// Bytes the value occupies in memory.
    pub(in crate::machine) fn size(self) -> u32 {
        match self {
            Kind::Int(width) => u32::from(width.bits / 8),
            Kind::Bool => 1,
            Kind::F32 => 4,
            Kind::F64 | Kind::Pointer => 8,
            Kind::Bytes(size) => size,
        }
    }

    /// Bytes the value's slot spans: whole words, so that an integer or a
    /// bool always fills its word and every op may read that word.
    pub(in crate::machine) fn slot_size(self) -> u32 {
        self.size().max(1).next_multiple_of(8)
    }
}

/// `ty` with distinct wrappers removed.
pub(in crate::machine) fn resolved<'i>(image: &'i Image<'_>, mut ty: TypeId) -> Option<&'i Type> {
    loop {
        match image.types.get(ty)? {
            Type::Distinct { underlying, .. } => ty = *underlying,
            other => return Some(other),
        }
    }
}

impl Machine {
    /// How values of `ty` are represented.
    pub(in crate::machine) fn kind(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
    ) -> Result<Kind, Fault> {
        let kind = match resolved(image, ty) {
            Some(Type::Primitive(primitive)) => match primitive {
                PrimitiveType::Bool => Kind::Bool,
                PrimitiveType::F32 => Kind::F32,
                PrimitiveType::F64 => Kind::F64,
                PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode => {
                    Kind::Pointer
                },
                PrimitiveType::Void => Kind::Bytes(0),
                other => match other.integer_representation(image.target) {
                    Some(representation) => Kind::Int(Width {
                        bits: representation.bits,
                        signed: representation.signed,
                    }),
                    None => Kind::Bytes(self.size_of(image, ty)? as u32),
                },
            },
            Some(Type::Pointer { .. } | Type::Procedure { .. }) => Kind::Pointer,
            // A bare null literal is represented as a pointer-sized zero.
            Some(Type::Null) => Kind::Pointer,
            // Untyped integers are exact until coerced; 128 signed bits hold
            // every 64-bit literal of either signedness.
            Some(Type::UntypedInteger) => Kind::Int(Width {
                bits: 128,
                signed: true,
            }),
            Some(Type::UntypedFloat) => Kind::F64,
            Some(Type::Aggregate { definition, .. }) => {
                let underlying = image
                    .aggregates
                    .get(*definition)
                    .filter(|definition| {
                        matches!(
                            definition.key.kind,
                            AggregateKind::Enum | AggregateKind::EnumFlags
                        )
                    })
                    .and_then(|definition| definition.underlying);
                match underlying {
                    Some(underlying) => self.kind(image, underlying)?,
                    None => Kind::Bytes(self.size_of(image, ty)? as u32),
                }
            },
            _ => Kind::Bytes(self.size_of(image, ty)? as u32),
        };
        Ok(kind)
    }
}
