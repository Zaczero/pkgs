//! C scalar types and values: one tag for every width, and a value that is
//! that tag plus the scalar's C representation.

use jai_semantic_model::PrimitiveType;

/// A C scalar type. Every pointer is one `Pointer`; what it points to is not
/// part of the calling convention.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Scalar {
    U8,
    S8,
    U16,
    S16,
    U32,
    S32,
    U64,
    S64,
    U128,
    S128,
    F32,
    F64,
    Pointer,
}

/// Each scalar that is a primitive, with that primitive.
const PRIMITIVES: [(Scalar, PrimitiveType); 12] = [
    (Scalar::U8, PrimitiveType::U8),
    (Scalar::S8, PrimitiveType::S8),
    (Scalar::U16, PrimitiveType::U16),
    (Scalar::S16, PrimitiveType::S16),
    (Scalar::U32, PrimitiveType::U32),
    (Scalar::S32, PrimitiveType::S32),
    (Scalar::U64, PrimitiveType::U64),
    (Scalar::S64, PrimitiveType::S64),
    (Scalar::U128, PrimitiveType::U128),
    (Scalar::S128, PrimitiveType::S128),
    (Scalar::F32, PrimitiveType::F32),
    (Scalar::F64, PrimitiveType::F64),
];

impl Scalar {
    /// The integer scalar with `bits` bits and the given signedness.
    pub fn integer(bits: u16, signed: bool) -> Option<Self> {
        PRIMITIVES
            .into_iter()
            .map(|(scalar, _)| scalar)
            .find(|scalar| {
                scalar.is_integer()
                    && scalar.size() * 8 == usize::from(bits)
                    && scalar.signed() == signed
            })
    }

    /// The scalar a primitive crosses as; `bool` is a byte. `None` for a
    /// primitive that is not a C scalar.
    pub fn of_primitive(primitive: PrimitiveType) -> Option<Self> {
        let primitive = match primitive {
            PrimitiveType::Bool => PrimitiveType::U8,
            primitive => primitive,
        };
        PRIMITIVES
            .into_iter()
            .find_map(|(scalar, candidate)| (candidate == primitive).then_some(scalar))
    }

    fn is_integer(self) -> bool {
        !matches!(self, Self::F32 | Self::F64 | Self::Pointer)
    }

    pub fn size(self) -> usize {
        match self {
            Self::U8 | Self::S8 => 1,
            Self::U16 | Self::S16 => 2,
            Self::U32 | Self::S32 | Self::F32 => 4,
            Self::U64 | Self::S64 | Self::F64 | Self::Pointer => 8,
            Self::U128 | Self::S128 => 16,
        }
    }

    fn signed(self) -> bool {
        matches!(
            self,
            Self::S8 | Self::S16 | Self::S32 | Self::S64 | Self::S128
        )
    }
}

/// A scalar in its C representation: native-endian bytes in a slot aligned
/// for any scalar, a SysV `__int128` included.
#[repr(C, align(16))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct NativeScalar(pub(crate) [u8; 16]);

/// A C scalar value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScalarValue {
    ty: Scalar,
    native: NativeScalar,
}

impl ScalarValue {
    /// The `ty` value whose C representation begins `bytes`. Bytes past the
    /// end of a short slice read as zero.
    pub fn from_native(ty: Scalar, bytes: &[u8]) -> Self {
        let mut native = NativeScalar::default();
        let size = ty.size().min(bytes.len());
        native.0[..size].copy_from_slice(&bytes[..size]);
        Self { ty, native }
    }

    pub fn pointer(address: u64) -> Self {
        Self::from_native(Scalar::Pointer, &address.to_ne_bytes())
    }

    pub fn ty(&self) -> Scalar {
        self.ty
    }

    /// The value's C representation, exactly its type's size.
    pub fn native(&self) -> &[u8] {
        &self.native.0[..self.ty.size()]
    }

    /// The value as `T`, when it has `T`'s scalar type.
    pub fn get<T: CScalar>(&self) -> Option<T> {
        (self.ty == T::SCALAR).then(|| T::from_native(self.native()))
    }

    /// The address a pointer value holds.
    pub fn address(&self) -> Option<u64> {
        (self.ty == Scalar::Pointer)
            .then(|| u64::from_ne_bytes(self.native.0[..8].try_into().expect("8 bytes")))
    }

    /// An integer value, sign- or zero-extended by its type.
    pub fn integer(&self) -> Option<i128> {
        if !self.ty.is_integer() {
            return None;
        }
        let bits = self.ty.size() as u32 * 8;
        let raw = i128::from_ne_bytes(self.native.0);
        let shift = 128 - bits;
        Some(if self.ty.signed() {
            (raw << shift) >> shift
        } else {
            (((raw as u128) << shift) >> shift) as i128
        })
    }
}

/// The physical scalar and its conversion for one prepared argument position.
#[derive(Clone, Copy, Debug)]
pub struct PreparedScalarArg {
    pub(crate) target: Scalar,
    pub(crate) conversion: jai_abi::CDefaultConversion,
}

impl PreparedScalarArg {
    /// Representation of the unpromoted actual in a source storage slot.
    pub fn source(self) -> Scalar {
        use jai_abi::CDefaultConversion::*;
        match self.conversion {
            None => self.target,
            F32ToF64 => Scalar::F32,
            IntegerToS32 {
                source_bits,
                signed,
            } => Scalar::integer(source_bits.max(8), signed)
                .expect("supported ABI integer conversion"),
        }
    }

    /// Accept the selected source or an already converted ABI value. A fixed
    /// argument has no default conversion and must match exactly.
    pub fn marshal(self, input: ScalarValue) -> Result<ScalarValue, crate::FfiError> {
        if input.ty() == self.target {
            return Ok(input);
        }
        if input.ty() != self.source() {
            return Err(crate::FfiError::Call(format!(
                "native scalar argument has type {:?}, expected {:?}",
                input.ty(),
                self.source()
            )));
        }
        Ok(match self.conversion {
            jai_abi::CDefaultConversion::None => input,
            jai_abi::CDefaultConversion::F32ToF64 => {
                f64::from(input.get::<f32>().expect("checked f32 source")).into()
            },
            jai_abi::CDefaultConversion::IntegerToS32 { .. } => {
                (input.integer().expect("checked integer source") as i32).into()
            },
        })
    }
}

/// A Rust type that is a C scalar.
pub trait CScalar: Copy {
    const SCALAR: Scalar;
    fn from_native(bytes: &[u8]) -> Self;
    fn to_native(self) -> ScalarValue;
}

macro_rules! c_scalars {
    ($($rust:ty => $scalar:ident),* $(,)?) => {$(
        impl CScalar for $rust {
            const SCALAR: Scalar = Scalar::$scalar;
            fn from_native(bytes: &[u8]) -> Self {
                <$rust>::from_ne_bytes(bytes.try_into().expect("the scalar's size"))
            }
            fn to_native(self) -> ScalarValue {
                ScalarValue::from_native(Scalar::$scalar, &self.to_ne_bytes())
            }
        }
    )*};
}

c_scalars! {
    u8 => U8, i8 => S8, u16 => U16, i16 => S16, u32 => U32, i32 => S32,
    u64 => U64, i64 => S64, u128 => U128, i128 => S128, f32 => F32, f64 => F64,
}

impl<T: CScalar> From<T> for ScalarValue {
    fn from(value: T) -> Self {
        value.to_native()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_lookups_agree_and_integers_extend_by_signedness() {
        for (scalar, primitive) in PRIMITIVES {
            assert_eq!(Scalar::of_primitive(primitive), Some(scalar));
        }
        assert_eq!(Scalar::of_primitive(PrimitiveType::Bool), Some(Scalar::U8));
        assert_eq!(Scalar::integer(16, true), Some(Scalar::S16));
        assert_eq!(Scalar::integer(128, false), Some(Scalar::U128));
        assert_eq!(Scalar::integer(24, false), None);

        assert_eq!(ScalarValue::from(-2_i8).integer(), Some(-2));
        assert_eq!(ScalarValue::from(0xFE_u8).integer(), Some(0xFE));
        assert_eq!(ScalarValue::from(u128::MAX).integer(), Some(-1));
    }
}
