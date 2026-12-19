use jai_memory::Representation;
use jai_semantic_model::{ConstantValue, FloatBits, FloatLiteral, FloatWidth};
use num_bigint::BigInt;

use super::super::{Fault, ScalarRepresentation};
use super::{representation_fault, write_bytes};

pub(in crate::machine) enum ScalarConstant<'a> {
    Integer(&'a BigInt),
    Bool(bool),
    Character(u32),
    Null,
    Float(&'a FloatLiteral),
}

impl<'a> ScalarConstant<'a> {
    pub(in crate::machine) fn from_constant(value: &'a ConstantValue) -> Option<Self> {
        Some(match value {
            ConstantValue::Integer(value) => Self::Integer(value),
            ConstantValue::Bool(value) => Self::Bool(*value),
            ConstantValue::Character(value) => Self::Character(*value),
            ConstantValue::Null => Self::Null,
            ConstantValue::Float(value) => Self::Float(value),
            _ => return None,
        })
    }

    pub(in crate::machine) fn write<R: Clone>(
        self,
        floating_target: bool,
        out: &mut Representation<R>,
    ) -> Result<(), Fault> {
        match self {
            Self::Integer(value) if floating_target => {
                let value = FloatLiteral {
                    lexeme: format!("{value}.0"),
                    kind: jai_parse::NumberKind::DecimalFloat,
                };
                ScalarConstant::Float(&value).write(false, out)
            },
            Self::Integer(value) => {
                let value = super::super::exec::integer_constant_bits(value)?;
                let size = out.len().min(16);
                write_bytes(out, 0, &value.to_le_bytes()[..size])
            },
            Self::Bool(value) => write_bytes(out, 0, &[u8::from(value)]),
            Self::Character(value) => {
                let size = out.len().min(4);
                write_bytes(out, 0, &value.to_le_bytes()[..size])
            },
            Self::Null => out
                .fill_initialized(0..out.len(), 0)
                .map(drop)
                .map_err(representation_fault),
            Self::Float(literal) => {
                let width = match out.len() {
                    4 => FloatWidth::F32,
                    8 => FloatWidth::F64,
                    size => {
                        return Err(Fault::new(format!(
                            "float literal `{}` has unsupported destination width {size}",
                            literal.lexeme.replace('_', ""),
                        )));
                    },
                };
                let bits = literal.bits_at_width(width).map_err(|error| {
                    Fault::new(format!(
                        "float literal `{}`: {error}",
                        literal.lexeme.replace('_', ""),
                    ))
                })?;
                match bits {
                    FloatBits::F32(bits) => write_bytes(out, 0, &bits.to_le_bytes()),
                    FloatBits::F64(bits) => write_bytes(out, 0, &bits.to_le_bytes()),
                }
            },
        }
    }
}

pub fn folded_scalar<R: Clone>(
    value: &ConstantValue,
    target: ScalarRepresentation,
) -> Result<Option<Representation<R>>, Fault> {
    let Some(value) = ScalarConstant::from_constant(value) else {
        return Ok(None);
    };
    let size = target.size()?;
    let mut out = Representation::zeroed(size).map_err(representation_fault)?;
    value.write(matches!(target, ScalarRepresentation::Float(_)), &mut out)?;
    Ok(Some(out))
}

pub(in crate::machine) fn scalar_projection<R: Clone>(
    value: &Representation<R>,
    shape: ScalarRepresentation,
) -> Result<Option<ConstantValue>, Fault> {
    if value.len() != shape.size()? {
        return Err(Fault::new(
            "scalar projection has the wrong declared extent",
        ));
    }
    if !matches!(
        value
            .reference(0..value.len())
            .map_err(representation_fault)?,
        jai_memory::ReferenceObservation::Absent
    ) {
        return Ok(None);
    }
    let bytes = value
        .initialized_bytes(0..value.len())
        .map_err(representation_fault)?;
    Ok(Some(match shape {
        ScalarRepresentation::Bool => ConstantValue::Bool(bytes[0] != 0),
        ScalarRepresentation::Integer(width) => ConstantValue::Integer(if width.signed {
            BigInt::from_signed_bytes_le(bytes)
        } else {
            BigInt::from_bytes_le(num_bigint::Sign::Plus, bytes)
        }),
        ScalarRepresentation::Float(FloatWidth::F32) => {
            ConstantValue::Float(FloatLiteral::from_bit_pattern(FloatBits::F32(
                u32::from_le_bytes(bytes.try_into().unwrap()),
            )))
        },
        ScalarRepresentation::Float(FloatWidth::F64) => {
            ConstantValue::Float(FloatLiteral::from_bit_pattern(FloatBits::F64(
                u64::from_le_bytes(bytes.try_into().unwrap()),
            )))
        },
    }))
}
