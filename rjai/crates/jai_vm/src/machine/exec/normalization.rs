use jai_semantic_model::{FloatBits, FloatWidth, IntegerRepresentation};

use super::*;
use crate::machine::decode::Width;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScalarRepresentation {
    Bool,
    Integer(IntegerRepresentation),
    Float(FloatWidth),
}

impl ScalarRepresentation {
    pub(in crate::machine) fn size(self) -> Result<usize, Fault> {
        match self {
            Self::Bool => Ok(1),
            Self::Integer(width) if matches!(width.bits, 8 | 16 | 32 | 64 | 128) => {
                Ok(usize::from(width.bits / 8))
            },
            Self::Integer(_) => Err(Fault::new("invalid integer normalization width")),
            Self::Float(FloatWidth::F32) => Ok(4),
            Self::Float(FloatWidth::F64) => Ok(8),
        }
    }

    fn integer_width(self) -> Option<Width> {
        match self {
            Self::Bool => Some(Width {
                bits: 8,
                signed: false,
            }),
            Self::Integer(width) => Some(Width {
                bits: width.bits,
                signed: width.signed,
            }),
            Self::Float(_) => None,
        }
    }
}

/// A selected pure storage operation, not an expression or executable body.
/// Copy and projection preserve initializedness and original reference objects;
/// Address-preserving integer views keep provenance; other numeric conversions
/// have the same interpretation-erasing writes as execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValueNormalizationAction {
    Copy,
    Project(std::ops::Range<usize>),
    Numeric {
        source: ScalarRepresentation,
        target: ScalarRepresentation,
        checked: bool,
    },
}

pub fn normalize<R: Clone>(
    value: &Representation<R>,
    action: &ValueNormalizationAction,
) -> Result<Representation<R>, Fault> {
    let (source, target, checked) = match action {
        ValueNormalizationAction::Copy => {
            return value
                .project(0..value.len())
                .map_err(|error| Fault::new(error.to_string()));
        },
        ValueNormalizationAction::Project(range) => {
            return value
                .project(range.clone())
                .map_err(|error| Fault::new(error.to_string()));
        },
        ValueNormalizationAction::Numeric {
            source,
            target,
            checked,
        } => (*source, *target, *checked),
    };
    if value.len() != source.size()? {
        return Err(Fault::new(
            "numeric normalization source has the wrong declared extent",
        ));
    }
    let size = target.size()?;
    if matches!(source, ScalarRepresentation::Float(_)) && source == target {
        return value
            .project(0..value.len())
            .map_err(|error| Fault::new(error.to_string()));
    }
    let bytes = value
        .initialized_bytes(0..value.len())
        .map_err(crate::machine::memory::representation_fault)?;
    let mut raw = [0; 16];
    raw[..bytes.len()].copy_from_slice(bytes);
    let bits = u128::from_le_bytes(raw);
    let source_float = match source {
        ScalarRepresentation::Float(FloatWidth::F32) => Some(FloatBits::F32(bits as u32)),
        ScalarRepresentation::Float(FloatWidth::F64) => Some(FloatBits::F64(bits as u64)),
        _ => None,
    };
    let normalized = if let Some(source) = source_float {
        match target {
            ScalarRepresentation::Bool => u128::from(float_truth(source)),
            ScalarRepresentation::Integer(_) => {
                float_to_integer(source, target.integer_width().unwrap(), checked)? as u128
            },
            ScalarRepresentation::Float(width) => {
                u128::from(float_cast(source, width == FloatWidth::F64))
            },
        }
    } else {
        let from = source.integer_width().unwrap();
        let value = match source {
            ScalarRepresentation::Bool => i128::from(bits != 0),
            _ => wrap(bits as i128, from),
        };
        match target {
            ScalarRepresentation::Bool => u128::from(value != 0),
            ScalarRepresentation::Integer(_) => {
                integer_cast(value, from, target.integer_width().unwrap(), checked)? as u128
            },
            ScalarRepresentation::Float(width) => {
                u128::from(integer_to_float(value, from, width == FloatWidth::F64))
            },
        }
    };
    if matches!(
        (source, target),
        (
            ScalarRepresentation::Integer(_),
            ScalarRepresentation::Integer(_)
        )
    ) && size == bytes.len()
        && bytes == &normalized.to_le_bytes()[..size]
    {
        return value
            .project(0..value.len())
            .map_err(|error| Fault::new(error.to_string()));
    }
    Representation::initialized(&normalized.to_le_bytes()[..size])
        .map_err(|error| Fault::new(error.to_string()))
}

pub(super) fn integer_cast(
    value: i128,
    from: Width,
    to: Width,
    checked: bool,
) -> Result<i128, Fault> {
    if checked && !fits_cast(value, from, to) {
        let value = if from.signed {
            value.to_string()
        } else {
            (value as u128).to_string()
        };
        return Err(Fault::program_behavior(
            ProgramBehaviorKind::CastBounds,
            format!("cast of {value} does not fit {}", width_name(to)),
        ));
    }
    Ok(wrap(value, to))
}

pub(super) fn integer_to_float(value: i128, from: Width, double: bool) -> u64 {
    if double {
        let value = if from.signed {
            value as f64
        } else {
            (value as u128) as f64
        };
        value.to_bits()
    } else {
        let value = if from.signed {
            value as f32
        } else {
            (value as u128) as f32
        };
        u64::from(value.to_bits())
    }
}

pub(super) fn float_to_integer(source: FloatBits, to: Width, checked: bool) -> Result<i128, Fault> {
    let converted = jai_semantic_model::truncate_float_to_integer(source, IntegerRepresentation {
        bits: to.bits,
        signed: to.signed,
    })
    .map_err(|_| {
        Fault::program_behavior(
            ProgramBehaviorKind::CastBounds,
            "nonfinite floating-point value is not representable as an integer",
        )
    })?;
    if checked && !converted.fits {
        return Err(Fault::program_behavior(
            ProgramBehaviorKind::CastBounds,
            format!(
                "floating-point value truncated toward zero does not fit {}",
                width_name(to)
            ),
        ));
    }
    Ok(wrap(converted.bits as i128, to))
}

pub(super) fn float_truth(source: FloatBits) -> bool {
    match source {
        FloatBits::F32(bits) => bits & 0x7FFF_FFFF != 0,
        FloatBits::F64(bits) => bits & 0x7FFF_FFFF_FFFF_FFFF != 0,
    }
}

pub(super) fn float_cast(source: FloatBits, double: bool) -> u64 {
    match (source, double) {
        (FloatBits::F32(bits), false) => u64::from(bits),
        (FloatBits::F64(bits), true) => bits,
        (FloatBits::F32(bits), true) => f64::from(f32::from_bits(bits)).to_bits(),
        (FloatBits::F64(bits), false) => u64::from((f64::from_bits(bits) as f32).to_bits()),
    }
}
