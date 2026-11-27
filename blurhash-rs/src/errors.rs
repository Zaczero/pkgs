use std::fmt;

use thiserror::Error;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Axis {
    X,
    Y,
}

impl fmt::Display for Axis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::X => "x",
            Self::Y => "y",
        })
    }
}

#[derive(Debug, Error)]
pub(crate) enum BlurhashError {
    #[error("width and height must be positive, got {width}x{height}")]
    InvalidImageDimensions { width: usize, height: usize },
    #[error("image dimensions {width}x{height} exceed the supported storage size")]
    ImageDimensionsTooLarge { width: usize, height: usize },
    #[error("RGB buffer must contain {expected} bytes, got {got}")]
    InvalidRGBBufferLength { expected: usize, got: usize },
    #[error("{axis} component count must be between 1 and 9, got {got}")]
    InvalidComponentCount { axis: Axis, got: String },
    #[error("blurhash contains an invalid value at index {index}")]
    BlurhashMalformed { index: usize },
    #[error("blurhash must contain {expected} bytes, got {got}")]
    BlurhashLengthMismatch { expected: usize, got: usize },
    #[error("punch must be finite and nonnegative")]
    InvalidPunch,
}
