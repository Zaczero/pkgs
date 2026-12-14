//! The crate-wide error type with boxed domain details.
//!
//! Core modules return [`Result`]; the Python boundary converts exactly once
//! (`impl From<Error> for PyErr` in `crate::py::errors`, which also owns the
//! exception classes). Domain vocabulary stays in the owning module —
//! `GeometryErrorKind` in `geometry`, `CrsError` in `crs`, `IoError` in `io`,
//! `FrameError` in `crs::frame` — and composes
//! here. One owned box carries every error kind.

mod batch;

pub(crate) use batch::{BatchError, BatchResult};
use thiserror::Error as ThisError;

use crate::FrameError;
use crate::crs::CrsError;
use crate::geometry::GeometryErrorKind;
use crate::io::IoError;

/// The same coordinate failure may be reported by an in-core kernel or
/// wrapped with CRS endpoints by a cached PROJ operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CrsReason {
    OutsideProjectionDomain,
    InvalidCoordinate,
    InvalidCrs,
    OperationUnavailable,
    ResourceUnavailable,
    MissingGrid,
    MissingEpoch,
    Other,
}

impl CrsReason {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::OutsideProjectionDomain => "outside_projection_domain",
            Self::InvalidCoordinate => "invalid_coordinate",
            Self::InvalidCrs => "invalid_crs",
            Self::OperationUnavailable => "operation_unavailable",
            Self::ResourceUnavailable => "resource_unavailable",
            Self::MissingGrid => "missing_grid",
            Self::MissingEpoch => "missing_epoch",
            Self::Other => "other",
        }
    }
}

/// Entropy acquisition and representable resource-size failures.
#[derive(Debug, ThisError)]
pub(crate) enum ResourceError {
    #[error("operating system entropy acquisition failed")]
    Entropy,
    #[error("resource size arithmetic overflowed")]
    SizeOverflow,
    #[error("{0}")]
    SizeOverflowContext(&'static str),
}

/// Crate-wide result alias. The error parameter defaults to [`Error`] so core
/// signatures read `Result<T>`, while explicit forms (`Result<T, PyErr>`)
/// still work under the same import.
pub(crate) type Result<T, E = Error> = std::result::Result<T, E>;

/// The crate error, with boxed domain details.
// The `std::io::Error` naming precedent: the crate error IS named `Error`.
#[expect(
    clippy::error_impl_error,
    reason = "the crate's public error type deliberately follows the standard library Error naming convention"
)]
#[derive(Debug, ThisError)]
#[error(transparent)]
#[repr(transparent)]
pub struct Error(Box<ErrorKind>);

/// The domain error kinds. Adding a kind forces a deliberate Python exception
/// classification in `py::errors` (the conversion match has no wildcard arm).
#[derive(Debug, ThisError)]
pub(crate) enum ErrorKind {
    /// An exhausted implementation seam in the nonpublishing integration build.
    ///
    /// This is neither an input/domain rejection nor a completed public contract.
    #[error("integration incomplete: {component}: {missing}")]
    IntegrationIncomplete {
        /// Owner whose available actions were exhausted.
        component: &'static str,
        /// The required implementation fact still absent at that seam.
        missing: Box<str>,
    },
    /// Private interruption consumed inside the same held geometry request.
    #[error("unpublished coordinate selection requires readmission")]
    SelectionPolicyChanged,
    #[error(transparent)]
    Geometry(#[from] GeometryErrorKind),
    #[error(transparent)]
    Crs(#[from] CrsError),
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error(transparent)]
    Resource(#[from] ResourceError),
}

impl Error {
    pub(crate) fn crs_reason(&self) -> CrsReason {
        match self.kind() {
            ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_)) => {
                CrsReason::OutsideProjectionDomain
            },
            ErrorKind::Geometry(GeometryErrorKind::Projection(failure)) => failure.reason,
            ErrorKind::Geometry(GeometryErrorKind::NonFiniteCoordinate) => {
                CrsReason::InvalidCoordinate
            },
            ErrorKind::Crs(
                CrsError::Create { reason, .. }
                | CrsError::Transform { reason, .. }
                | CrsError::TransformCreate { reason, .. },
            ) => *reason,
            ErrorKind::Crs(CrsError::MissingEpoch) => CrsReason::MissingEpoch,
            ErrorKind::Crs(CrsError::InvalidDefinition(_)) => CrsReason::InvalidCrs,
            ErrorKind::Geometry(_)
            | ErrorKind::Crs(_)
            | ErrorKind::Frame(_)
            | ErrorKind::Io(_)
            | ErrorKind::Resource(_)
            | ErrorKind::IntegrationIncomplete { .. }
            | ErrorKind::SelectionPolicyChanged => CrsReason::Other,
        }
    }

    pub(crate) fn is_projection_domain(&self) -> bool {
        self.crs_reason() == CrsReason::OutsideProjectionDomain
    }

    pub(crate) fn kind(&self) -> &ErrorKind {
        &self.0
    }

    pub(crate) fn with_parse_position(mut self, position: usize) -> Self {
        if let ErrorKind::Io(error) = self.0.as_mut() {
            error.set_position_if_missing(position);
        }
        self
    }

    pub(crate) fn with_parse_position_offset(mut self, offset: usize) -> Self {
        if let ErrorKind::Io(error) = self.0.as_mut() {
            error.offset_position(offset);
        }
        self
    }

    pub(crate) fn with_parse_path(mut self, path: &str) -> Self {
        if let ErrorKind::Io(error) = self.0.as_mut() {
            error.set_path_if_missing(path);
        }
        self
    }
}

impl From<ErrorKind> for Error {
    fn from(kind: ErrorKind) -> Self {
        Self(Box::new(kind))
    }
}

impl From<GeometryErrorKind> for Error {
    fn from(error: GeometryErrorKind) -> Self {
        ErrorKind::Geometry(error).into()
    }
}

impl From<CrsError> for Error {
    fn from(error: CrsError) -> Self {
        ErrorKind::Crs(error).into()
    }
}

impl From<IoError> for Error {
    fn from(error: IoError) -> Self {
        ErrorKind::Io(error).into()
    }
}

impl From<FrameError> for Error {
    fn from(error: FrameError) -> Self {
        ErrorKind::Frame(error).into()
    }
}

impl From<ResourceError> for Error {
    fn from(error: ResourceError) -> Self {
        ErrorKind::Resource(error).into()
    }
}

impl From<std::convert::Infallible> for Error {
    fn from(error: std::convert::Infallible) -> Self {
        match error {}
    }
}

/// A `ParseError` format tag identifying the malformed serialized, mapping,
/// grid-cell, or point-code input. PyErr decoration lives in `crate::py::errors`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParseFormat {
    Wkt,
    Wkb,
    GeoJson,
    GeoInterface,
    GeoArrow,
    GeoParquet,
    Mvt,
    Mlt,
    H3,
    S2,
    Geohash,
    Tile,
    Quadkey,
    Polyline,
    PlusCode,
    OsmShortlink,
    Pickle,
}

impl ParseFormat {
    pub(crate) const ALL: [Self; 17] = [
        Self::Wkt,
        Self::Wkb,
        Self::GeoJson,
        Self::GeoInterface,
        Self::GeoArrow,
        Self::GeoParquet,
        Self::Mvt,
        Self::Mlt,
        Self::H3,
        Self::S2,
        Self::Geohash,
        Self::Tile,
        Self::Quadkey,
        Self::Polyline,
        Self::PlusCode,
        Self::OsmShortlink,
        Self::Pickle,
    ];

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Wkt => "wkt",
            Self::Wkb => "wkb",
            Self::GeoJson => "geojson",
            Self::GeoInterface => "geo_interface",
            Self::GeoArrow => "geoarrow",
            Self::GeoParquet => "geoparquet",
            Self::Mvt => "mvt",
            Self::Mlt => "mlt",
            Self::H3 => "h3",
            Self::S2 => "s2",
            Self::Geohash => "geohash",
            Self::Tile => "tile",
            Self::Quadkey => "quadkey",
            Self::Polyline => "polyline",
            Self::PlusCode => "pluscode",
            Self::OsmShortlink => "osm_shortlink",
            Self::Pickle => "pickle",
        }
    }

    pub(crate) const fn display(self) -> &'static str {
        match self {
            Self::Wkt => "WKT",
            Self::Wkb => "WKB",
            Self::GeoJson => "GeoJSON",
            Self::GeoInterface => "__geo_interface__ mapping",
            Self::GeoArrow => "GeoArrow",
            Self::GeoParquet => "GeoParquet",
            Self::Mvt => "MVT",
            Self::Mlt => "MLT",
            Self::H3 => "H3",
            Self::S2 => "S2",
            Self::Geohash => "geohash",
            Self::Tile => "tile",
            Self::Quadkey => "quadkey",
            Self::Polyline => "polyline",
            Self::PlusCode => "plus code",
            Self::OsmShortlink => "osm shortlink",
            Self::Pickle => "pickle",
        }
    }
}
