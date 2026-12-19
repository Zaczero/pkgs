//! Typed scalars and borrowed aggregate bytes cross a prepared native signature.

use crate::{CScalar, NativeValueKind, ScalarValue};

#[derive(Clone, Debug, PartialEq)]
pub enum FfiArgument<'a> {
    Scalar(ScalarValue),
    Aggregate(&'a [u8]),
}

impl<T: CScalar> From<T> for FfiArgument<'_> {
    fn from(value: T) -> Self {
        Self::Scalar(value.into())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FfiValue {
    Unit,
    Scalar(ScalarValue),
    Aggregate(Vec<u8>),
}

impl<T: CScalar> From<T> for FfiValue {
    fn from(value: T) -> Self {
        Self::Scalar(value.into())
    }
}

impl FfiValue {
    pub fn from_native(kind: NativeValueKind, bytes: &[u8]) -> Self {
        match kind {
            NativeValueKind::Scalar(scalar) => {
                Self::Scalar(ScalarValue::from_native(scalar, bytes))
            },
            NativeValueKind::Aggregate => Self::Aggregate(bytes.to_vec()),
        }
    }

    pub fn native_bytes(&self, kind: NativeValueKind, size: usize) -> Option<&[u8]> {
        match (self, kind) {
            (Self::Scalar(value), NativeValueKind::Scalar(scalar))
                if value.ty() == scalar && value.native().len() == size =>
            {
                Some(value.native())
            },
            (Self::Aggregate(bytes), NativeValueKind::Aggregate) if bytes.len() == size => {
                Some(bytes)
            },
            _ => None,
        }
    }
}
