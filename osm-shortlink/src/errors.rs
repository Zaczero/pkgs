use std::fmt;

use thiserror::Error;

use crate::codec::MAX_ZOOM;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Coordinate {
    Longitude,
    Latitude,
}

impl fmt::Display for Coordinate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Longitude => "longitude",
            Self::Latitude => "latitude",
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub(crate) enum DecodeError {
    #[error("shortlink is too short")]
    TooShort,
    #[error("shortlink is too long")]
    TooLong,
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub(crate) enum EncodeError {
    #[error("zoom must be between 0 and {MAX_ZOOM}, got {zoom}")]
    ZoomOutOfRange { zoom: u8 },
    #[error("{coordinate} must be finite")]
    NonFiniteCoordinate { coordinate: Coordinate },
}
