//! The top-level `gometry` exception hierarchy and the single Rust→Python error
//! seam.
//!
//! Invalid values derive from `GeometryError(ValueError)`, wrong geometry kinds
//! from `GeometryTypeError(TypeError)`, and bounded computation refusals from
//! `ResourceLimitError(RuntimeError)`. Numeric representation failures use
//! `OverflowError`; allocation and operating-system failures keep their built-in
//! categories. Recovery classes do not share an artificial common base.
//!
//! The [`From<Error>`] conversion is the one classification gate: it matches
//! every domain kind exhaustively with no wildcard arm, so adding an error
//! variant forces a deliberate exception-class decision. One-off boundary
//! failures with domain meaning but no structured variant raise the right
//! class directly (`GeometryError::new_err(...)`, `parse_error(...)`).

use pyo3::exceptions::{PyOverflowError, PyRuntimeError, PyTypeError, PyUserWarning, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyString;
use pyo3::{create_exception, ffi};

use crate::error::{BatchError, Error, ErrorKind, ResourceError};
use crate::geometry::GeometryErrorKind as G;
use crate::{Crs, ValidationIssue};

impl From<BatchError> for PyErr {
    fn from(error: BatchError) -> Self {
        match error {
            BatchError::Batch(error) => error.into(),
            BatchError::Row { row, error } => {
                // Precision failures own their address, including an explicit
                // absence of a row for scalar or group-level obstructions.
                let has_address = matches!(
                    error.kind(),
                    ErrorKind::Geometry(G::PrecisionIncompatible { .. })
                );
                let err = Self::from(error);
                Python::attach(|py| {
                    if !has_address
                        && (err.is_instance_of::<GeometryError>(py)
                            || err.is_instance_of::<GeometryTypeError>(py))
                    {
                        drop(err.value(py).setattr("row", row));
                    }
                });
                crate::note_array_row(err, row)
            },
        }
    }
}

create_exception!(
    gometry,
    GeometryError,
    PyValueError,
    "A geometry, parameter, metadata value, or requested operation precision is incompatible."
);
create_exception!(
    gometry,
    GeometryTypeError,
    PyTypeError,
    "An operation received a geometry of the wrong kind."
);
create_exception!(
    gometry,
    ResourceLimitError,
    PyRuntimeError,
    "An operation exceeded its output or computation budget."
);
create_exception!(
    gometry,
    RepresentabilityError,
    PyOverflowError,
    "An exact geometric result cannot be represented in binary64."
);
create_exception!(
    gometry,
    InvalidGeometryError,
    GeometryError,
    "A geometry violates a structural or numeric rule."
);
create_exception!(
    gometry,
    CRSError,
    GeometryError,
    "A CRS could not be created, identified, exported, or used."
);
create_exception!(
    gometry,
    CRSMismatchError,
    CRSError,
    "Operands carry incompatible CRS or coordinate-epoch metadata."
);
create_exception!(
    gometry,
    TransformError,
    CRSError,
    "A coordinate transform could not be built or failed to run."
);
create_exception!(
    gometry,
    ParseError,
    GeometryError,
    "Serialized, mapping, grid-cell, or point-code input is malformed."
);
create_exception!(
    gometry,
    AccuracyWarning,
    PyUserWarning,
    "A CRS transform used a lower-accuracy fallback because a required grid is unavailable."
);

/// Raise `GeometryTypeError` for a one-off wrong-geometry-kind boundary
/// failure (the structured wrong-kind variants route here automatically).
pub(crate) fn geometry_type_err(message: impl Into<String>) -> PyErr {
    GeometryTypeError::new_err(message.into())
}

/// Raise `GeometryTypeError` carrying structured `expected` and `got` kinds.
pub(crate) fn geometry_type_err_with(
    message: impl Into<String>,
    expected: &'static str,
    got: Option<&str>,
) -> PyErr {
    with_attrs(geometry_type_err(message), &[
        ("expected", Attr::Str(expected)),
        ("got", Attr::OptionalStr(got)),
    ])
}

/// Populate `GeometryTypeError.got` when an upstream core kernel raised a
/// wrong-kind error without access to the Python receiver's concrete kind.
pub(crate) fn note_geometry_type_got(err: PyErr, got: &str) -> PyErr {
    Python::attach(|py| {
        if err.is_instance_of::<GeometryTypeError>(py) {
            let value = err.value(py);
            let missing_got = value.getattr("got").ok().is_none_or(|attr| attr.is_none());
            if missing_got {
                drop(value.setattr("got", got));
            }
        }
    });
    err
}

/// Populate `GeometryTypeError.got` from a scalar `PyGeometry` receiver.
pub(crate) fn note_scalar_geometry_type_got(err: PyErr, geom: &crate::PyGeometry) -> PyErr {
    note_geometry_type_got(err, geom.shape.shape().geometry_type())
}

/// Use the failing logical row's kind. A batch-wide failure can only name
/// a kind if all present rows agree.
pub(crate) fn note_array_geometry_type_got(err: PyErr, array: &crate::PyGeometryArray) -> PyErr {
    Python::attach(|py| {
        if !err.is_instance_of::<GeometryTypeError>(py) {
            return;
        }
        let value = err.value(py);
        let missing_got = value.getattr("got").ok().is_none_or(|attr| attr.is_none());
        if !missing_got {
            return;
        }
        let row_index = value
            .getattr("row")
            .ok()
            .and_then(|attr| attr.extract::<usize>().ok());
        let mut rows = array.row_operation();
        let kind = if let Some(idx) = row_index {
            rows.present_row_at(idx).map(|row| row.row().kind())
        } else {
            let mut kinds = rows.present_rows().map(|row| row.row().kind());
            kinds.next().filter(|first| {
                array.storage().uniform_kind().is_some() || kinds.all(|kind| kind == *first)
            })
        };
        if let Some(kind) = kind {
            drop(value.setattr("got", kind.geometry_type()));
        }
    });
    err
}

/// Raise `GeometryError` tagged with a stable machine-readable `.code`.
pub(crate) fn geometry_error_with_code(message: impl Into<String>, code: &'static str) -> PyErr {
    with_attrs(GeometryError::new_err(message.into()), &[(
        "code",
        Attr::Str(code),
    )])
}

pub(crate) fn resource_limit_error(
    message: impl Into<String>,
    code: &'static str,
    parameter: &'static str,
    limit: usize,
) -> PyErr {
    with_attrs(ResourceLimitError::new_err(message.into()), &[
        ("code", Attr::Str(code)),
        ("parameter", Attr::Str(parameter)),
        ("limit", Attr::Count(limit)),
    ])
}

fn geometry_type_err_with_expected(message: String, expected: &'static str) -> PyErr {
    geometry_type_err_with(message, expected, None)
}

/// A boundary parameter error carrying its public parameter name. Token
/// parsers use this when the rejected value is textual rather than numeric.
pub(crate) fn parameter_error(message: impl Into<String>, param: &str) -> PyErr {
    with_attrs(GeometryError::new_err(message.into()), &[(
        "param",
        Attr::Str(param),
    )])
}

/// A boundary parameter error carrying an integral value. Grid depth and
/// budget validation use this rather than dropping the structured value-lane
/// attributes at the PyO3 seam.
pub(crate) fn integer_parameter_error(
    message: impl Into<String>,
    param: &str,
    value: i64,
) -> PyErr {
    with_attrs(GeometryError::new_err(message.into()), &[
        ("param", Attr::Str(param)),
        ("value", Attr::Int(value)),
    ])
}

/// A boundary parameter error carrying its public floating-point value.
pub(crate) fn float_parameter_error(message: impl Into<String>, param: &str, value: f64) -> PyErr {
    with_attrs(GeometryError::new_err(message.into()), &[
        ("param", Attr::Str(param)),
        ("value", Attr::Float(value)),
    ])
}

/// Construct a CRS mismatch with the same structured contract as the core
/// `FrameError` conversion.  Public boundary code must not hand-roll a bare
/// `CRSMismatchError`, because callers recover by inspecting these fields.
pub(crate) fn crs_mismatch_error(
    message: impl Into<String>,
    left: Option<&str>,
    right: Option<&str>,
    index: Option<usize>,
) -> PyErr {
    let error = with_attrs(CRSMismatchError::new_err(message.into()), &[
        ("field", Attr::Str("crs")),
        ("left", Attr::OptionalStr(left)),
        ("right", Attr::OptionalStr(right)),
    ]);
    match index {
        Some(index) => with_attrs(error, &[("index", Attr::Count(index))]),
        None => error,
    }
}

/// Construct an epoch mismatch with the same structured contract as the core
/// `FrameError` conversion.
pub(crate) fn epoch_mismatch_error(
    message: impl Into<String>,
    left: Option<f64>,
    right: Option<f64>,
    index: Option<usize>,
) -> PyErr {
    let error = with_attrs(CRSMismatchError::new_err(message.into()), &[
        ("field", Attr::Str("epoch")),
        ("left", Attr::OptionalFloat(left)),
        ("right", Attr::OptionalFloat(right)),
    ]);
    match index {
        Some(index) => with_attrs(error, &[("index", Attr::Count(index))]),
        None => error,
    }
}

pub(crate) use crate::error::ParseFormat;

pub(crate) fn parse_error(message: impl Into<String>, format: ParseFormat) -> PyErr {
    with_attrs(ParseError::new_err(message.into()), &[(
        "format",
        Attr::Str(format.label()),
    )])
}

pub(crate) fn parse_error_at(
    message: impl Into<String>,
    format: ParseFormat,
    position: usize,
) -> PyErr {
    with_attrs(ParseError::new_err(message.into()), &[
        ("format", Attr::Str(format.label())),
        ("position", Attr::Count(position)),
    ])
}

/// Own the Python projection of a geometry validity issue.  Callers pass the
/// issue itself rather than recovering fields from its display text, so row
/// context and structural diagnostics survive every ingress path unchanged.
pub(crate) fn invalid_geometry_issue(issue: &ValidationIssue, row: Option<usize>) -> PyErr {
    let message = row
        .filter(|_| issue.code != "coordinate_axes_mismatch")
        .map_or_else(
            || issue.detail.clone(),
            |row| format!("geometry {row} is invalid: {}", issue.detail),
        );
    with_attrs(InvalidGeometryError::new_err(message), &[
        ("row", Attr::OptionalCount(row)),
        ("path", Attr::OptionalStr(issue.path.as_deref())),
        ("code", Attr::Str(issue.code)),
        ("detail", Attr::Str(&issue.detail)),
        (
            "location",
            Attr::OptionalPoint(issue.location.map(|point| (point.x, point.y))),
        ),
    ])
}

/// Tag a `ParseError`'s `.format` after the fact (for `map_err` over a
/// kernel that returns a bare message).
pub(crate) fn tag_parse_format(err: PyErr, format: ParseFormat) -> PyErr {
    with_attrs(err, &[("format", Attr::Str(format.label()))])
}

enum Attr<'a> {
    Str(&'a str),
    OptionalStr(Option<&'a str>),
    Int(i64),
    /// A native count or index, carried exactly into the Python int.
    Count(usize),
    Float(f64),
    OptionalFloat(Option<f64>),
    OptionalCount(Option<usize>),
    OptionalPoint(Option<(f64, f64)>),
}

/// Best-effort structured attributes on a fresh error: handlers read
/// `e.left`/`e.right`/`e.format` instead of parsing the message. A failed
/// setattr never masks the error itself.
fn with_attrs(err: PyErr, attrs: &[(&str, Attr<'_>)]) -> PyErr {
    Python::attach(|py| {
        let exception = err.value(py);
        for (name, attr) in attrs {
            drop(match attr {
                Attr::Str(s) => exception.setattr(*name, *s),
                Attr::OptionalStr(optional) => exception.setattr(*name, *optional),
                Attr::Int(i) => exception.setattr(*name, *i),
                Attr::Float(f) => exception.setattr(*name, *f),
                Attr::OptionalFloat(optional) => exception.setattr(*name, *optional),
                Attr::Count(count) => exception.setattr(*name, *count),
                Attr::OptionalCount(optional) => exception.setattr(*name, *optional),
                Attr::OptionalPoint(optional) => exception.setattr(*name, *optional),
            });
        }
    });
    err
}

enum NativeResource {
    Entropy,
    Overflow,
    OverflowContext(&'static str),
}

impl NativeResource {
    fn into_py_err(self) -> PyErr {
        match self {
            Self::Entropy => Python::attach(|py| {
                // SAFETY: the interpreter is attached and the message is static.
                unsafe {
                    ffi::PyErr_SetString(
                        ffi::PyExc_OSError,
                        c"operating system entropy acquisition failed".as_ptr(),
                    );
                }
                PyErr::fetch(py)
            }),
            Self::Overflow => native_size_overflow_error(),
            Self::OverflowContext(message) => native_overflow_error(message),
        }
    }
}

/// Raise the fixed native overflow exception without creating a Rust error
/// object. The C setter takes the static message and PyO3 owns version-specific
/// exception adoption.
pub(crate) fn native_size_overflow_error() -> PyErr {
    Python::attach(|py| {
        // SAFETY: the active interpreter owns the public exception type and
        // the C string has static storage for the duration of the call.
        unsafe {
            ffi::PyErr_SetString(
                ffi::PyExc_OverflowError,
                c"resource size arithmetic overflowed".as_ptr(),
            );
        }
        debug_assert!(PyErr::occurred(py));
        PyErr::fetch(py)
    })
}

/// Materialize an overflow exception from a Python-owned string. The string
/// conversion is fallible and uses Python's allocator; no Rust `String` or
/// lazy PyO3 error state is introduced here.
pub(crate) fn native_overflow_error(message: &str) -> PyErr {
    Python::attach(|py| {
        let message = match PyString::from_bytes(py, message.as_bytes()) {
            Ok(message) => message,
            Err(error) => return error,
        };
        // SAFETY: `message` is a live Python string in the attached
        // interpreter, and the exception type is a public CPython singleton.
        unsafe {
            ffi::PyErr_SetObject(ffi::PyExc_OverflowError, message.as_ptr());
        }
        debug_assert!(PyErr::occurred(py));
        PyErr::fetch(py)
    })
}

fn native_crs_exponent_overflow_error() -> PyErr {
    Python::attach(|py| {
        // SAFETY: the attached interpreter owns the built-in exception type,
        // and the C string has static storage.
        unsafe {
            ffi::PyErr_SetString(
                ffi::PyExc_OverflowError,
                c"certified geodesic exponent range overflowed".as_ptr(),
            );
        }
        debug_assert!(PyErr::occurred(py));
        PyErr::fetch(py)
    })
}

fn native_resource(error: &Error) -> Option<NativeResource> {
    match error.kind() {
        ErrorKind::Resource(kind) => Some(match kind {
            ResourceError::Entropy => NativeResource::Entropy,
            ResourceError::SizeOverflow => NativeResource::Overflow,
            ResourceError::SizeOverflowContext(message) => NativeResource::OverflowContext(message),
        }),
        ErrorKind::Geometry(_)
        | ErrorKind::Crs(_)
        | ErrorKind::Io(_)
        | ErrorKind::Frame(_)
        | ErrorKind::IntegrationIncomplete { .. }
        | ErrorKind::SelectionPolicyChanged => None,
    }
}

impl From<crate::crs::TransformFailure> for PyErr {
    fn from(failure: crate::crs::TransformFailure) -> Self {
        failure.error.into_py_err(failure.coordinate)
    }
}

impl From<Error> for PyErr {
    fn from(error: Error) -> Self {
        error.into_py_err(None)
    }
}

impl Error {
    /// Only raw coordinate operations supply a C-flat coordinate index. Geometry
    /// callers attach their logical row independently at the batch boundary.
    fn into_py_err(self, coordinate: Option<usize>) -> PyErr {
        use crate::FrameError as F;
        use crate::crs::CrsError as C;
        let error = self;
        if let Some(resource) = native_resource(&error) {
            drop(error);
            return resource.into_py_err();
        }
        if matches!(
            error.kind(),
            ErrorKind::Crs(crate::crs::CrsError::GeodesicExponentOverflow)
        ) {
            drop(error);
            return native_crs_exponent_overflow_error();
        }
        let message = match error.kind() {
            ErrorKind::Io(error) => error.display_message(),
            ErrorKind::Geometry(_)
            | ErrorKind::Crs(_)
            | ErrorKind::Frame(_)
            | ErrorKind::Resource(_)
            | ErrorKind::IntegrationIncomplete { .. }
            | ErrorKind::SelectionPolicyChanged => error.to_string(),
        };
        match error.kind() {
            ErrorKind::SelectionPolicyChanged | ErrorKind::IntegrationIncomplete { .. } => {
                PyRuntimeError::new_err(message)
            },
            ErrorKind::Geometry(kind) => match kind {
                G::PrecisionIncompatible { operation, address } => {
                    use crate::geometry::PrecisionAddress;
                    let (row, group) = match *address {
                        PrecisionAddress::Scalar => (None, None),
                        PrecisionAddress::Row(row) => (Some(row), None),
                        PrecisionAddress::Group(group) => (None, Some(group)),
                    };
                    with_attrs(GeometryError::new_err(message), &[
                        ("code", Attr::Str("precision_incompatible")),
                        ("operation", Attr::Str(operation)),
                        ("row", Attr::OptionalCount(row)),
                        ("group", Attr::OptionalCount(group)),
                    ])
                },
                G::ModelMismatch { operation, .. } => {
                    with_attrs(GeometryError::new_err(message), &[
                        ("code", Attr::Str("model_mismatch")),
                        ("operation", Attr::Str(operation)),
                    ])
                },
                // Wrong geometry kind for the operation → GeometryTypeError
                // (a TypeError subclass — you handed the operation a geometry
                // of the wrong type).
                G::LineStringRequired | G::LinealRequired | G::SidedBufferRequiresLineal => {
                    geometry_type_err_with_expected(message, "LineString or MultiLineString")
                },
                G::PointRequired { .. } => geometry_type_err_with_expected(message, "Point"),
                G::PointSplitterRequired => {
                    geometry_type_err_with_expected(message, "Point or MultiPoint")
                },
                G::PolygonRequired | G::CoveragePolygonalRequired => {
                    geometry_type_err_with_expected(message, "Polygon or MultiPolygon")
                },
                G::FrechetLineStringRequired => geometry_type_err_with_expected(
                    message,
                    "LineString or single-line MultiLineString",
                ),
                G::SinglePolygonRequired => geometry_type_err_with_expected(message, "Polygon"),
                G::CurveOrSurfaceUnsupported { operation, kind }
                | G::CurveGeodesicUnsupported { operation, kind }
                | G::ArcDistortion { operation, kind } => with_attrs(
                    geometry_type_err_with(message, "a simple-feature geometry", Some(kind)),
                    &[("operation", Attr::Str(operation))],
                ),
                // Invalid parameter values → the generic GeometryError (the
                // stdlib raise-ValueError idiom; the message names the kwarg).
                G::NonFinite { param, value }
                | G::NonNegativeFinite(param, value)
                | G::PositiveFinite(param, value)
                | G::Parameter { param, value, .. } => {
                    with_attrs(GeometryError::new_err(message), &[
                        ("param", Attr::Str(param)),
                        ("value", Attr::Float(*value)),
                    ])
                },
                G::NegativeSidedBufferDistance
                | G::InvalidRectangle
                | G::InvalidGeographicRectangle
                | G::InvalidMeasureRange(..)
                | G::SubstringOrder(..)
                | G::UnrepresentableGridCoordinate
                | G::InvalidDe9imPattern(_)
                | G::AntipodalSphericalEdge
                | G::FullRequiresGeographicSpace
                | G::SelectedExteriorRequiresGeographicSpace
                | G::SelectedRingSupportRequiresGeographicSpace
                | G::UnsupportedFullEncoding { .. } => GeometryError::new_err(message),
                G::PicklePayload(_) => parse_error(message, ParseFormat::Pickle),
                G::OffsetCapacityExceeded | G::ExactCoordinateOutOfRange => {
                    PyOverflowError::new_err(message)
                },
                G::ExactRatioZeroDenominator
                | G::ExactNodeCollision { .. }
                | G::ExactUnexpectedContact { .. }
                | G::NativeRefinementMismatch
                | G::ExactCyclicOrder { .. }
                | G::ExactGlobalFace { .. } => PyRuntimeError::new_err(message),
                G::UnrepresentableOutput { operation, .. }
                | G::ExactEmbeddingUnrepresentable { operation, .. } => {
                    with_attrs(RepresentabilityError::new_err(message), &[
                        ("code", Attr::Str("output_unrepresentable")),
                        ("operation", Attr::Str(operation)),
                    ])
                },
                G::ExactEmbeddingSearchLimit { operation, .. }
                | G::GeographicGridWorkLimit { operation, .. } => {
                    with_attrs(ResourceLimitError::new_err(message), &[
                        ("code", Attr::Str("work_limit")),
                        ("operation", Attr::Str(operation)),
                    ])
                },
                G::GeneratedOutputTooLarge {
                    operation,
                    parameter,
                    produced,
                    limit,
                } => with_attrs(ResourceLimitError::new_err(message), &[
                    ("code", Attr::Str("output_limit")),
                    ("operation", Attr::Str(operation)),
                    ("parameter", Attr::Str(parameter)),
                    ("produced", Attr::Count(*produced)),
                    ("limit", Attr::Count(*limit)),
                ]),
                // In-core projection failures → TransformError; an
                // unsupported projected CRS is a CRS problem.
                G::Projection(_) | G::ProjectionDomain(_) => {
                    with_attrs(TransformError::new_err(message), &[
                        ("code", Attr::Str(error.crs_reason().label())),
                        ("coordinate_index", Attr::OptionalCount(coordinate)),
                    ])
                },
                G::Invalid(_) | G::NonFiniteCoordinate if coordinate.is_some() => {
                    with_attrs(InvalidGeometryError::new_err(message), &[
                        (
                            "code",
                            Attr::Str(crate::error::CrsReason::InvalidCoordinate.label()),
                        ),
                        ("coordinate_index", Attr::OptionalCount(coordinate)),
                    ])
                },
                // Structural and content rule violations → InvalidGeometryError.
                G::NonFiniteCoordinate
                | G::CoordinateLength(..)
                | G::CoordinateAxesMismatch { .. }
                | G::CoordinateRange { .. }
                | G::MalformedCsrOffsets
                | G::RingTooShort(_)
                | G::EmptyLinework
                | G::AntimeridianSplitFailed(_)
                | G::AntimeridianPoleOrdinates
                | G::Triangulation(_)
                | G::Voronoi(_)
                | G::OrdinateDropped(_)
                | G::MissingMeasure
                | G::NonMonotonicMeasure
                | G::MeasureOverwrite
                | G::MissingZ
                | G::LineStringTooShort
                | G::UnrepairableLineString
                | G::UnrepairableMultiLineString
                | G::RepairFailed(_)
                | G::Invalid(_) => InvalidGeometryError::new_err(message),
                G::EmptyGeometrySequence { operation } | G::InvalidCoverage { operation } => {
                    with_attrs(InvalidGeometryError::new_err(message), &[(
                        "operation",
                        Attr::Str(operation),
                    )])
                },
            },
            ErrorKind::Crs(kind) => match kind {
                // Transform construction/execution → TransformError.
                C::TransformCreate { from, to, .. } | C::Transform { from, to, .. } => {
                    with_attrs(TransformError::new_err(message), &[
                        ("code", Attr::Str(error.crs_reason().label())),
                        ("coordinate_index", Attr::OptionalCount(coordinate)),
                        ("source", Attr::Str(from)),
                        ("target", Attr::Str(to)),
                    ])
                },
                // Every other CRS failure → CRSError.
                C::VerticalUnits { crs, .. }
                | C::MetricUnits { crs, .. }
                | C::GeodesicUnits { crs, .. }
                | C::Create { crs, .. }
                | C::Export { crs, .. }
                | C::Identify { crs, .. } => with_attrs(CRSError::new_err(message), &[
                    ("crs", Attr::Str(crs)),
                    ("code", Attr::Str(error.crs_reason().label())),
                ]),
                C::GeodesicExponentOverflow => {
                    unreachable!("exponent overflow is handled before formatting")
                },
                C::InvalidDefinition(_) | C::MissingEpoch | C::EmptyGeometry | C::Message(_) => {
                    with_attrs(CRSError::new_err(message), &[(
                        "code",
                        Attr::Str(error.crs_reason().label()),
                    )])
                },
            },
            // Malformed serialized input → ParseError, regardless of format
            // (`e.format` names which codec rejected it).
            ErrorKind::Io(error) => with_attrs(ParseError::new_err(message), &[
                ("format", Attr::Str(error.format_label())),
                ("position", Attr::OptionalCount(error.position())),
                ("path", Attr::OptionalStr(error.path())),
            ]),
            ErrorKind::Frame(kind) => match kind {
                // Operands or collection items disagree on frame metadata;
                // `e.left`/`e.right` carry the two frames for programmatic
                // recovery (reproject and retry) without message parsing.
                F::CrsMismatch { left, right, .. } => {
                    with_attrs(CRSMismatchError::new_err(message), &[
                        ("field", Attr::Str("crs")),
                        ("left", Attr::OptionalStr(left.as_ref().map(Crs::as_str))),
                        ("right", Attr::OptionalStr(right.as_ref().map(Crs::as_str))),
                    ])
                },
                F::EpochMismatch { left, right, .. } => {
                    with_attrs(CRSMismatchError::new_err(message), &[
                        ("field", Attr::Str("epoch")),
                        ("left", Attr::OptionalFloat(*left)),
                        ("right", Attr::OptionalFloat(*right)),
                    ])
                },
                F::SharedCrs {
                    index,
                    first,
                    other,
                    ..
                } => with_attrs(CRSMismatchError::new_err(message), &[
                    ("field", Attr::Str("crs")),
                    ("left", Attr::OptionalStr(first.as_ref().map(Crs::as_str))),
                    ("right", Attr::OptionalStr(other.as_ref().map(Crs::as_str))),
                    ("index", Attr::Count(*index)),
                ]),
                F::SharedEpoch {
                    index,
                    first,
                    other,
                    ..
                } => with_attrs(CRSMismatchError::new_err(message), &[
                    ("field", Attr::Str("epoch")),
                    ("left", Attr::OptionalFloat(*first)),
                    ("right", Attr::OptionalFloat(*other)),
                    ("index", Attr::Count(*index)),
                ]),
                F::EmbeddedCrsConflict {
                    explicit, embedded, ..
                } => with_attrs(CRSMismatchError::new_err(message), &[
                    ("field", Attr::Str("crs")),
                    ("left", Attr::OptionalStr(Some(explicit.as_str()))),
                    ("right", Attr::OptionalStr(Some(embedded.as_str()))),
                ]),
                F::OutputSridConflict {
                    geometry_crs,
                    destination,
                    ..
                } => with_attrs(CRSMismatchError::new_err(message), &[
                    ("field", Attr::Str("crs")),
                    ("left", Attr::OptionalStr(Some(geometry_crs.as_str()))),
                    ("right", Attr::OptionalStr(Some(destination.as_str()))),
                ]),
                // `epoch ⟹ crs` violated at a Space::new construction boundary
                // — a CRS-domain error, like its siblings (ValueError subclass).
                // Deliberately no left/right/index (single-geometry invariant).
                F::EpochRequiresCrs | F::EpochRequiresAdmittedCrs { .. } => {
                    CRSError::new_err(message)
                },
            },
            ErrorKind::Resource(_) => unreachable!("resource errors are handled before formatting"),
        }
    }
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add("GeometryError", py.get_type::<GeometryError>())?;
    m.add(
        "InvalidGeometryError",
        py.get_type::<InvalidGeometryError>(),
    )?;
    m.add("GeometryTypeError", py.get_type::<GeometryTypeError>())?;
    m.add("ResourceLimitError", py.get_type::<ResourceLimitError>())?;
    m.add(
        "RepresentabilityError",
        py.get_type::<RepresentabilityError>(),
    )?;
    m.add("CRSError", py.get_type::<CRSError>())?;
    m.add("CRSMismatchError", py.get_type::<CRSMismatchError>())?;
    m.add("TransformError", py.get_type::<TransformError>())?;
    m.add("ParseError", py.get_type::<ParseError>())?;
    m.add("AccuracyWarning", py.get_type::<AccuracyWarning>())?;
    // Class-level None defaults for the structured attributes: operation-
    // raised errors set real values per instance (`with_attrs`); hand-built
    // instances read None instead of AttributeError.
    let geometry = py.get_type::<GeometryError>();
    for name in ["code", "operation", "row", "group", "param", "value"] {
        geometry.setattr(name, py.None())?;
    }
    let resource_limit = py.get_type::<ResourceLimitError>();
    for name in ["code", "operation", "parameter", "produced", "limit"] {
        resource_limit.setattr(name, py.None())?;
    }
    let representability = py.get_type::<RepresentabilityError>();
    representability.setattr("code", py.None())?;
    representability.setattr("operation", py.None())?;
    py.get_type::<CRSError>().setattr("crs", py.None())?;
    py.get_type::<InvalidGeometryError>()
        .setattr("operation", py.None())?;
    for name in ["row", "coordinate_index", "path", "detail", "location"] {
        py.get_type::<InvalidGeometryError>()
            .setattr(name, py.None())?;
    }
    py.get_type::<TransformError>()
        .setattr("coordinate_index", py.None())?;
    py.get_type::<TransformError>()
        .setattr("source", py.None())?;
    py.get_type::<TransformError>()
        .setattr("target", py.None())?;
    py.get_type::<ParseError>().setattr("format", py.None())?;
    py.get_type::<ParseError>().setattr("position", py.None())?;
    py.get_type::<ParseError>().setattr("path", py.None())?;
    let geometry_type = py.get_type::<GeometryTypeError>();
    geometry_type.setattr("expected", py.None())?;
    geometry_type.setattr("got", py.None())?;
    geometry_type.setattr("row", py.None())?;
    let mismatch = py.get_type::<CRSMismatchError>();
    mismatch.setattr("field", py.None())?;
    mismatch.setattr("left", py.None())?;
    mismatch.setattr("right", py.None())?;
    mismatch.setattr("index", py.None())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::{PyOSError, PyOverflowError, PyRuntimeError, PyTypeError, PyValueError};
    use pyo3::prelude::*;

    use super::{GeometryError, RepresentabilityError, ResourceLimitError, native_overflow_error};
    use crate::error::{Error, ResourceError};
    use crate::geometry::GeometryErrorKind;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn recovery_categories_do_not_conflate_types_values_and_computation() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let error: PyErr = Error::from(GeometryErrorKind::LineStringRequired).into();
            assert!(error.is_instance_of::<PyTypeError>(py));
            assert!(!error.is_instance_of::<PyValueError>(py));
            assert_eq!(
                error
                    .value(py)
                    .getattr("expected")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "LineString or MultiLineString"
            );
            let error: PyErr = Error::from(GeometryErrorKind::OffsetCapacityExceeded).into();
            assert!(error.is_instance_of::<PyOverflowError>(py));
            assert!(!error.is_instance_of::<PyValueError>(py));
            let error: PyErr = Error::from(GeometryErrorKind::ExactRatioZeroDenominator).into();
            assert!(error.is_instance_of::<PyRuntimeError>(py));
            assert!(!error.is_instance_of::<PyValueError>(py));
            let error: PyErr = Error::from(crate::error::ErrorKind::IntegrationIncomplete {
                component: "source admission",
                missing: "complete current common-bank law".into(),
            })
            .into();
            assert!(error.get_type(py).is(py.get_type::<PyRuntimeError>()));
            assert!(!error.is_instance_of::<GeometryError>(py));
            assert!(!error.is_instance_of::<ResourceLimitError>(py));
            assert!(error.to_string().contains("source admission"));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn fixed_native_failures_keep_classification_after_annotations() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            for (error, expected_type, message) in [
                (
                    Error::from(ResourceError::Entropy),
                    py.get_type::<PyOSError>(),
                    "operating system entropy acquisition failed",
                ),
                (
                    Error::from(ResourceError::SizeOverflow),
                    py.get_type::<PyOverflowError>(),
                    "resource size arithmetic overflowed",
                ),
                (
                    Error::from(crate::crs::CrsError::GeodesicExponentOverflow),
                    py.get_type::<PyOverflowError>(),
                    "certified geodesic exponent range overflowed",
                ),
            ] {
                let error = error
                    .with_parse_position(7)
                    .with_parse_position_offset(11)
                    .with_parse_path("member 3");
                let error: PyErr = error.into();
                assert!(error.get_type(py).is(&expected_type));
                assert_eq!(error.value(py).str().unwrap().to_str().unwrap(), message);
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn contextual_overflow_keeps_its_message() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let error: PyErr = Error::from(ResourceError::SizeOverflowContext(
                "coordinate count overflow",
            ))
            .into();
            assert!(error.is_instance_of::<PyOverflowError>(py));
            assert_eq!(
                error
                    .value(py)
                    .str()
                    .expect("overflow str")
                    .to_str()
                    .unwrap(),
                "coordinate count overflow"
            );
            drop(error);

            let error: PyErr = Error::from(ResourceError::SizeOverflow).into();
            assert!(error.is_instance_of::<PyOverflowError>(py));
            assert_eq!(
                error
                    .value(py)
                    .str()
                    .expect("overflow str")
                    .to_str()
                    .unwrap(),
                "resource size arithmetic overflowed"
            );
            drop(error);

            let error = native_overflow_error("row count overflow");
            assert!(error.is_instance_of::<PyOverflowError>(py));
            assert_eq!(
                error
                    .value(py)
                    .str()
                    .expect("overflow str")
                    .to_str()
                    .unwrap(),
                "row count overflow"
            );
            drop(error);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn output_refusals_have_distinct_codes_and_preserve_attributes() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let cases = [
                (
                    GeometryErrorKind::UnrepresentableOutput {
                        operation: "intersection",
                        detail: " outside the output domain".into(),
                    },
                    "output_unrepresentable",
                    "intersection",
                    "output could not be represented as a contained geometry",
                ),
                (
                    GeometryErrorKind::ExactEmbeddingUnrepresentable {
                        operation: "intersection",
                        constructed: 3,
                    },
                    "output_unrepresentable",
                    "intersection",
                    "cannot be represented in binary64",
                ),
                (
                    GeometryErrorKind::ExactEmbeddingSearchLimit {
                        operation: "subdivide",
                        constructed: 5,
                        evaluations: 123,
                    },
                    "work_limit",
                    "subdivide",
                    "could not certify a binary64 embedding within its search budget \
                     (123 evaluations over 5 constructed vertices)",
                ),
                (
                    GeometryErrorKind::GeneratedOutputTooLarge {
                        operation: "segmentize",
                        parameter: "max_length",
                        produced: 17,
                        limit: 16,
                    },
                    "output_limit",
                    "segmentize",
                    "would generate",
                ),
            ];
            for (kind, code, operation, message_part) in cases {
                let error: PyErr = Error::from(kind).into();
                if code == "output_unrepresentable" {
                    assert!(error.is_instance_of::<RepresentabilityError>(py));
                    assert!(error.is_instance_of::<PyOverflowError>(py));
                } else {
                    assert!(error.is_instance_of::<ResourceLimitError>(py));
                }
                assert!(!error.is_instance_of::<GeometryError>(py));
                let value = error.value(py);
                assert_eq!(
                    value
                        .getattr("code")
                        .expect("refusal code")
                        .extract::<String>()
                        .expect("code string"),
                    code
                );
                let rendered = value.str().expect("error string");
                let message = rendered.to_str().expect("error message");
                assert!(message.contains(message_part), "{message}");
                assert_eq!(
                    value
                        .getattr("operation")
                        .expect("operation attribute")
                        .extract::<String>()
                        .expect("operation name"),
                    operation
                );
                if code == "output_limit" {
                    assert_eq!(
                        value
                            .getattr("parameter")
                            .expect("output parameter")
                            .extract::<String>()
                            .expect("parameter string"),
                        "max_length"
                    );
                    assert_eq!(
                        value
                            .getattr("produced")
                            .expect("produced count")
                            .extract::<usize>()
                            .expect("produced integer"),
                        17
                    );
                    assert_eq!(
                        value
                            .getattr("limit")
                            .expect("output limit")
                            .extract::<usize>()
                            .expect("limit integer"),
                        16
                    );
                }
            }
        });
    }
}
