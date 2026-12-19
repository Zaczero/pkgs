use num_bigint::{BigInt, Sign};
use num_traits::{One, Signed};

use super::float_bits::{FloatBits, FloatLiteralError, FloatWidth};
use super::values::{ConstantValue, FloatLiteral};
use crate::{
    PrimitiveType, SemanticImageRecords, SemanticRecords, TargetSpec, Type, TypeId, TypeInterner,
};

trait TypeRecordLookup {
    fn type_record(&self, id: TypeId) -> Option<std::sync::Arc<Type>>;
}

impl TypeRecordLookup for TypeInterner {
    fn type_record(&self, id: TypeId) -> Option<std::sync::Arc<Type>> {
        self.get_shared(id)
    }
}

impl TypeRecordLookup for SemanticRecords<'_> {
    fn type_record(&self, id: TypeId) -> Option<std::sync::Arc<Type>> {
        SemanticRecords::type_record(self, id)
    }
}

impl TypeRecordLookup for SemanticImageRecords<'_> {
    fn type_record(&self, id: TypeId) -> Option<std::sync::Arc<Type>> {
        SemanticImageRecords::type_record(self, id)
    }
}

/// Whether `value` is representable in a `bits`-wide integer of the given
/// signedness. Compares bit lengths, so a call on the overload-ranking path
/// allocates nothing.
pub fn integer_literal_fits(value: &BigInt, bits: u16, signed: bool) -> bool {
    let bits = u64::from(bits);
    let magnitude = value.magnitude();
    match (signed, value.sign()) {
        (false, Sign::Minus) => false,
        (false, _) => magnitude.bits() <= bits,
        (true, Sign::Minus) => {
            // The most negative value, -2^(bits-1), has one more bit of
            // magnitude than the most positive.
            magnitude.bits() < bits
                || (magnitude.bits() == bits && magnitude.trailing_zeros() == Some(bits - 1))
        },
        (true, _) => magnitude.bits() < bits,
    }
}

/// Source typing cannot be recovered from a constant payload: typed casts and
/// untyped literals can both use `ConstantValue::Integer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConstantOrigin {
    Untyped,
    /// Hexadecimal integer literals denote destination-width bit patterns.
    /// Binary and octal integer literals follow the same rule;
    /// decimal literals retain their strict signed range. `0h` is a float.
    UntypedRadixInteger,
    /// Defer the complement's finite bit width until an integer target is known.
    UntypedBitwiseComplement,
    TypedBitwiseComplement,
    Typed,
}

impl ConstantOrigin {
    pub const fn is_untyped(self) -> bool {
        matches!(
            self,
            Self::Untyped | Self::UntypedRadixInteger | Self::UntypedBitwiseComplement
        )
    }

    pub fn for_integer_literal(kind: jai_parse::NumberKind) -> Option<Self> {
        match kind {
            jai_parse::NumberKind::DecimalInteger => Some(Self::Untyped),
            jai_parse::NumberKind::HexInteger
            | jai_parse::NumberKind::BinaryInteger
            | jai_parse::NumberKind::OctalInteger => Some(Self::UntypedRadixInteger),
            jai_parse::NumberKind::DecimalFloat | jai_parse::NumberKind::HexFloat => None,
        }
    }

    pub fn preserved_on_constant_declaration(self, value: &ConstantValue) -> Option<Self> {
        match self {
            Self::UntypedBitwiseComplement | Self::TypedBitwiseComplement => Some(self),
            Self::Untyped if matches!(value, ConstantValue::String(_)) => Some(self),
            _ => None,
        }
    }

    /// Origin of a reference to the named constant, after declaration
    /// publication has removed direct-literal privileges. Untyped numeric
    /// declarations still use their selected untyped type as the fallback.
    pub fn on_constant_reference(self, value: &ConstantValue, actual: &crate::Type) -> Self {
        self.preserved_on_constant_declaration(value).unwrap_or({
            if matches!(
                actual,
                crate::Type::UntypedInteger | crate::Type::UntypedFloat
            ) {
                Self::Untyped
            } else {
                Self::Typed
            }
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConstantFit {
    Fits(u32),
    /// The source constant must be materialized as this destination-width integer.
    FitsInteger {
        cost: u32,
        value: BigInt,
    },
    Rejected,
    NotApplicable,
}

/// Integer conversion used when an integer value becomes a target pointer.
///
/// A narrower signed source is sign-extended, a narrower unsigned
/// source is zero-extended, and a wider source is truncated to pointer width.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntegerPointerCast {
    Identity,
    SignExtend,
    ZeroExtend,
    Truncate,
}

/// The width conversion an integer-to-pointer cast applies to its source.
pub fn integer_pointer_cast(
    source_bits: u16,
    source_signed: bool,
    target_bits: u16,
) -> Option<IntegerPointerCast> {
    if source_bits == 0 || target_bits == 0 {
        return None;
    }
    Some(match source_bits.cmp(&target_bits) {
        std::cmp::Ordering::Less if source_signed => IntegerPointerCast::SignExtend,
        std::cmp::Ordering::Less => IntegerPointerCast::ZeroExtend,
        std::cmp::Ordering::Equal => IntegerPointerCast::Identity,
        std::cmp::Ordering::Greater => IntegerPointerCast::Truncate,
    })
}

/// The pointer width of a target in bits, if it fits the integer cast model.
pub fn target_pointer_bits(target: &TargetSpec) -> Option<u16> {
    target
        .pointer_size()
        .checked_mul(8)
        .and_then(|bits| u16::try_from(bits).ok())
        .filter(|bits| *bits != 0)
}

/// Whether `address` is a nonzero, canonical unsigned address for `target`.
pub fn absolute_pointer_address_is_canonical(address: &BigInt, target: &TargetSpec) -> bool {
    let Some(pointer_bits) = target_pointer_bits(target) else {
        return false;
    };
    address.sign() != Sign::NoSign
        && normalize_integer_to_pointer(address, pointer_bits, false, target).as_ref()
            == Some(address)
}

/// Convert a typed integer's bits to the target pointer-width unsigned address.
///
/// The result is independent of host width and is canonical in
/// `0..2^pointer_bits(target)`.
pub fn normalize_integer_to_pointer(
    value: &BigInt,
    source_bits: u16,
    source_signed: bool,
    target: &TargetSpec,
) -> Option<BigInt> {
    use IntegerPointerCast::{Identity, SignExtend, Truncate, ZeroExtend};

    let target_bits = target_pointer_bits(target)?;
    let conversion = integer_pointer_cast(source_bits, source_signed, target_bits)?;
    let source_mask = (BigInt::one() << usize::from(source_bits)) - BigInt::one();
    let target_mask = (BigInt::one() << usize::from(target_bits)) - BigInt::one();
    let source = match conversion {
        SignExtend => normalize_integer_to_type(value, source_bits, true),
        ZeroExtend | Identity => normalize_integer_to_type(value, source_bits, false),
        Truncate => value & &source_mask,
    };
    Some(source & target_mask)
}

impl ConstantFit {
    pub fn cost(&self) -> Option<u32> {
        match self {
            Self::Fits(cost) | Self::FitsInteger { cost, .. } => Some(*cost),
            Self::Rejected | Self::NotApplicable => None,
        }
    }

    pub fn fitted_integer(&self) -> Option<&BigInt> {
        match self {
            Self::FitsInteger { value, .. } => Some(value),
            Self::Fits(_) | Self::Rejected | Self::NotApplicable => None,
        }
    }
}

pub fn normalize_integer_to_type(value: &BigInt, bits: u16, signed: bool) -> BigInt {
    let width = BigInt::one() << usize::from(bits);
    let mask = &width - BigInt::one();
    let mut result = value.clone() & mask;
    if signed {
        let sign_bit = BigInt::one() << usize::from(bits - 1);
        if result >= sign_bit {
            result -= width;
        }
    }
    result
}

fn integer_representation_for_type(
    mut ty: TypeId,
    types: &impl TypeRecordLookup,
    target: &TargetSpec,
) -> Option<(u16, bool)> {
    loop {
        match types.type_record(ty)?.as_ref() {
            Type::Primitive(primitive) => {
                let representation = primitive.integer_representation(target)?;
                return Some((representation.bits, representation.signed));
            },
            Type::Distinct { underlying, .. } => ty = *underlying,
            _ => return None,
        }
    }
}

fn integer_fits_float(value: &BigInt, primitive: PrimitiveType) -> bool {
    let magnitude = value.abs();
    let max = match primitive {
        PrimitiveType::F32 => (BigInt::one() << 128) - (BigInt::one() << 104),
        PrimitiveType::F64 => (BigInt::one() << 1024) - (BigInt::one() << 971),
        _ => return false,
    };
    magnitude <= max
}

fn float_fits_primitive(value: &super::values::FloatLiteral, primitive: PrimitiveType) -> bool {
    match value.bit_pattern() {
        Ok(Some(bits)) => matches!(
            (bits.width(), primitive),
            (
                super::float_bits::FloatWidth::F32,
                PrimitiveType::F32 | PrimitiveType::F64
            ) | (super::float_bits::FloatWidth::F64, PrimitiveType::F64)
        ),
        Ok(None) => true,
        Err(_) => false,
    }
}

/// Normalize a numeric constant after candidate selection chose a float target.
///
/// This owns only the payload conversion; it does not decide applicability or
/// ranking. A caller supplies the actual semantic type so a float source is
/// rounded at its checked width before any cross-width conversion.
pub fn normalize_float_constant(
    value: &ConstantValue,
    actual: TypeId,
    expected: PrimitiveType,
    types: &TypeInterner,
    target: &TargetSpec,
) -> Result<Option<ConstantValue>, FloatLiteralError> {
    normalize_float_constant_with_lookup(value, actual, expected, types, target)
}

pub fn normalize_float_constant_with_records(
    value: &ConstantValue,
    actual: TypeId,
    expected: PrimitiveType,
    records: &SemanticRecords<'_>,
    target: &TargetSpec,
) -> Result<Option<ConstantValue>, FloatLiteralError> {
    normalize_float_constant_with_lookup(value, actual, expected, records, target)
}

fn normalize_float_constant_with_lookup(
    value: &ConstantValue,
    actual: TypeId,
    expected: PrimitiveType,
    types: &impl TypeRecordLookup,
    target: &TargetSpec,
) -> Result<Option<ConstantValue>, FloatLiteralError> {
    let target_width = match expected {
        PrimitiveType::F32 => FloatWidth::F32,
        PrimitiveType::F64 => FloatWidth::F64,
        _ => return Ok(None),
    };
    let literal = match value {
        ConstantValue::Integer(integer)
            if matches!(
                types.type_record(actual).as_deref(),
                Some(Type::UntypedInteger)
            ) || integer_representation_for_type(actual, types, target).is_some() =>
        {
            FloatLiteral::from_bit_pattern(FloatBits::from_integer(integer, target_width)?)
        },
        ConstantValue::Float(literal) => {
            let source_width = if let Some(width) = float_width_for_type(actual, types) {
                width
            } else if matches!(
                types.type_record(actual).as_deref(),
                Some(Type::UntypedFloat)
            ) {
                literal.bit_pattern_width()?.unwrap_or(target_width)
            } else {
                return Ok(None);
            };
            literal.converted_to_width(source_width, target_width)?
        },
        _ => return Ok(None),
    };
    Ok(Some(ConstantValue::Float(literal)))
}

fn float_width_for_type(mut type_id: TypeId, types: &impl TypeRecordLookup) -> Option<FloatWidth> {
    loop {
        match types.type_record(type_id)?.as_ref() {
            Type::Distinct { underlying, .. } => type_id = *underlying,
            Type::Primitive(PrimitiveType::F32) => return Some(FloatWidth::F32),
            Type::Primitive(PrimitiveType::F64) => return Some(FloatWidth::F64),
            _ => return None,
        }
    }
}

/// Decide value fit and overload-ranking cost for one constant conversion.
/// Distinct targets admit only untyped constants through their representation;
/// typed values must already have the exact nominal type. `#type,isa` remains
/// governed by ordinary type conversion for typed values.
pub fn constant_fit(
    value: &ConstantValue,
    actual: TypeId,
    origin: ConstantOrigin,
    expected: TypeId,
    types: &TypeInterner,
    target: &TargetSpec,
) -> ConstantFit {
    constant_fit_with_lookup(value, actual, origin, expected, types, target)
}

/// Fit a value to a primitive target without requiring that primitive to have
/// been interned in the current type store.
pub fn constant_fit_for_primitive(
    value: &ConstantValue,
    actual: TypeId,
    origin: ConstantOrigin,
    expected: PrimitiveType,
    types: &TypeInterner,
    target: &TargetSpec,
) -> ConstantFit {
    constant_fit_for_type(
        value,
        actual,
        origin,
        None,
        &Type::Primitive(expected),
        types,
        target,
    )
}

pub fn constant_fit_with_records(
    value: &ConstantValue,
    actual: TypeId,
    origin: ConstantOrigin,
    expected: TypeId,
    records: &SemanticRecords<'_>,
    target: &TargetSpec,
) -> ConstantFit {
    constant_fit_with_lookup(value, actual, origin, expected, records, target)
}

pub fn constant_fit_for_primitive_image(
    value: &ConstantValue,
    actual: TypeId,
    origin: ConstantOrigin,
    expected: PrimitiveType,
    records: &SemanticImageRecords<'_>,
    target: &TargetSpec,
) -> ConstantFit {
    constant_fit_for_type(
        value,
        actual,
        origin,
        None,
        &Type::Primitive(expected),
        records,
        target,
    )
}

fn constant_fit_with_lookup(
    value: &ConstantValue,
    actual: TypeId,
    origin: ConstantOrigin,
    expected: TypeId,
    types: &impl TypeRecordLookup,
    target: &TargetSpec,
) -> ConstantFit {
    let Some(expected_type) = types.type_record(expected) else {
        return ConstantFit::NotApplicable;
    };
    constant_fit_for_type(
        value,
        actual,
        origin,
        Some(expected),
        &expected_type,
        types,
        target,
    )
}

fn constant_fit_for_type(
    value: &ConstantValue,
    actual: TypeId,
    origin: ConstantOrigin,
    expected: Option<TypeId>,
    expected_type: &Type,
    types: &impl TypeRecordLookup,
    target: &TargetSpec,
) -> ConstantFit {
    fn fitted(cost: u32) -> ConstantFit {
        ConstantFit::Fits(cost)
    }

    if matches!(origin, ConstantOrigin::TypedBitwiseComplement) {
        let Some((bits, signed)) = integer_representation_for_type(actual, types, target) else {
            return ConstantFit::NotApplicable;
        };
        let ConstantValue::Integer(value) = value else {
            return ConstantFit::NotApplicable;
        };
        let fitted = normalize_integer_to_type(value, bits, signed);
        let normalized = ConstantValue::Integer(fitted.clone());
        return match constant_fit_for_type(
            &normalized,
            actual,
            ConstantOrigin::Typed,
            expected,
            expected_type,
            types,
            target,
        ) {
            ConstantFit::Fits(cost) if fitted != *value => ConstantFit::FitsInteger {
                cost,
                value: fitted,
            },
            fit => fit,
        };
    }

    if matches!(origin, ConstantOrigin::Typed) && expected == Some(actual) {
        return fitted(0);
    }

    match expected_type {
        Type::Distinct {
            underlying,
            variant_flags,
            ..
        } => match origin {
            ConstantOrigin::Typed => {
                if variant_flags & Type::ISA_VARIANT != 0 {
                    ConstantFit::NotApplicable
                } else if expected == Some(actual) {
                    fitted(0)
                } else {
                    ConstantFit::Rejected
                }
            },
            ConstantOrigin::TypedBitwiseComplement => ConstantFit::NotApplicable,
            ConstantOrigin::Untyped
            | ConstantOrigin::UntypedRadixInteger
            | ConstantOrigin::UntypedBitwiseComplement => {
                match constant_fit_with_lookup(value, actual, origin, *underlying, types, target) {
                    ConstantFit::Fits(cost) if variant_flags & Type::ISA_VARIANT != 0 => {
                        ConstantFit::Fits(cost)
                    },
                    ConstantFit::FitsInteger { cost, value }
                        if variant_flags & Type::ISA_VARIANT != 0 =>
                    {
                        ConstantFit::FitsInteger { cost, value }
                    },
                    ConstantFit::Fits(cost) => {
                        // A distinct wrap must not displace an overload
                        // accepting the same literal's underlying representation.
                        ConstantFit::Fits(cost + 1)
                    },
                    ConstantFit::FitsInteger { cost, value } => {
                        // Preserve the target-width value through a distinct wrap.
                        ConstantFit::FitsInteger {
                            cost: cost + 1,
                            value,
                        }
                    },
                    fit => fit,
                }
            },
        },
        Type::Primitive(expected_primitive) => match origin {
            origin @ (ConstantOrigin::Untyped
            | ConstantOrigin::UntypedRadixInteger
            | ConstantOrigin::UntypedBitwiseComplement) => {
                if matches!(origin, ConstantOrigin::UntypedBitwiseComplement)
                    && expected_primitive.integer_representation(target).is_none()
                {
                    return ConstantFit::NotApplicable;
                }
                match (value, expected_primitive) {
                    (ConstantValue::Integer(value), primitive) => {
                        if let Some(representation) = primitive.integer_representation(target) {
                            let fitted_integer =
                                if matches!(origin, ConstantOrigin::UntypedBitwiseComplement) {
                                    Some(normalize_integer_to_type(
                                        value,
                                        representation.bits,
                                        representation.signed,
                                    ))
                                } else if origin == ConstantOrigin::UntypedRadixInteger
                                    && value.sign() != Sign::Minus
                                {
                                    if !integer_literal_fits(value, representation.bits, false) {
                                        return ConstantFit::Rejected;
                                    }
                                    Some(normalize_integer_to_type(
                                        value,
                                        representation.bits,
                                        representation.signed,
                                    ))
                                } else {
                                    None
                                };
                            let value_to_fit = fitted_integer.as_ref().unwrap_or(value);
                            if !integer_literal_fits(
                                value_to_fit,
                                representation.bits,
                                representation.signed,
                            ) {
                                return ConstantFit::Rejected;
                            }
                            let cost = u32::from(representation.bits).saturating_sub(u32::from(
                                matches!(primitive, PrimitiveType::S64 | PrimitiveType::U64),
                            ));
                            let changed = fitted_integer
                                .as_ref()
                                .is_some_and(|fitted| fitted != value);
                            match fitted_integer {
                                Some(value) if changed => ConstantFit::FitsInteger { cost, value },
                                _ => fitted(cost),
                            }
                        } else if matches!(primitive, PrimitiveType::F32 | PrimitiveType::F64) {
                            if !integer_fits_float(value, *primitive) {
                                return ConstantFit::Rejected;
                            }
                            fitted(256)
                        } else {
                            ConstantFit::NotApplicable
                        }
                    },
                    (
                        ConstantValue::Float(value),
                        primitive @ (PrimitiveType::F32 | PrimitiveType::F64),
                    ) => {
                        if !float_fits_primitive(value, *primitive) {
                            return ConstantFit::Rejected;
                        }
                        fitted(u32::from(*primitive != PrimitiveType::F32))
                    },
                    (ConstantValue::String(_), PrimitiveType::String) => fitted(0),
                    _ => ConstantFit::NotApplicable,
                }
            },
            ConstantOrigin::Typed => {
                let Some(actual_type) = types.type_record(actual) else {
                    return ConstantFit::NotApplicable;
                };
                let Type::Primitive(actual_primitive) = actual_type.as_ref() else {
                    return ConstantFit::NotApplicable;
                };
                match (value, actual_primitive, expected_primitive) {
                    (ConstantValue::Integer(integer), actual, expected)
                        if actual.integer_representation(target).is_some()
                            && expected.integer_representation(target).is_some() =>
                    {
                        let representation = expected.integer_representation(target).unwrap();
                        if integer_literal_fits(integer, representation.bits, representation.signed)
                        {
                            fitted(1024 + u32::from(representation.bits))
                        } else {
                            ConstantFit::Rejected
                        }
                    },
                    (ConstantValue::Float(_), PrimitiveType::F32, PrimitiveType::F64) => fitted(1),
                    _ => ConstantFit::NotApplicable,
                }
            },
            ConstantOrigin::TypedBitwiseComplement => ConstantFit::NotApplicable,
        },
        _ => ConstantFit::NotApplicable,
    }
}
