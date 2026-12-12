use thiserror::Error;

use crate::error::{CrsReason, Error as CrateError};
use crate::geometry::CoordinateAxes;

/// Logical output position, never a compact row index or a rendered Python key.
#[derive(Clone, Copy, Debug)]
pub enum PrecisionAddress {
    Scalar,
    Row(usize),
    Group(usize),
}

impl core::fmt::Display for PrecisionAddress {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Scalar => Ok(()),
            Self::Row(row) => write!(f, " at array row {row}"),
            Self::Group(group) => write!(f, " at dissolve group {group}"),
        }
    }
}

#[derive(Debug, Error)]
#[error("{message}")]
pub struct ProjectionFailure {
    pub(crate) reason: CrsReason,
    message: Box<str>,
}

#[derive(Debug, Error)]
pub enum GeometryErrorKind {
    /// The requested grid cannot represent a mandatory coordinate or native incidence.
    #[error(
        "{operation}: requested precision lattice is incompatible with the source geometry{address}"
    )]
    PrecisionIncompatible {
        operation: &'static str,
        address: PrecisionAddress,
    },
    /// Operand interpretations disagree after coordinate-frame admission.
    #[error(
        "{operation} requires compatible geometry models; got {left} and {right}; use with_space(...) or to_space(...) to align them"
    )]
    ModelMismatch {
        operation: Box<str>,
        left: &'static str,
        right: &'static str,
    },
    /// Opposite physical endpoints do not determine one minor great-circle arc.
    #[error("spherical edges between antipodal endpoints require an explicit waypoint")]
    AntipodalSphericalEdge,
    /// The whole physical surface cannot acquire a coordinate-plane interpretation.
    #[error("coordinate-free Full requires a chart or spherical Space, not Planar")]
    FullRequiresGeographicSpace,
    /// A selected surface side has no matching bounded coordinate-plane ring.
    #[error(
        "the selected polygon region cannot be represented by a bounded Planar ring; use to_space(...) for shape-preserving conversion"
    )]
    SelectedExteriorRequiresGeographicSpace,
    /// A collapsed geographic trace cannot be represented by Planar winding fill.
    #[error(
        "the selected polygon support cannot be represented by a bounded Planar ring; use to_space(...) for shape-preserving conversion"
    )]
    SelectedRingSupportRequiresGeographicSpace,
    /// Coordinate-free Full has no representation in the requested coordinate
    /// format. An owning serialization retains the value without inventing cuts.
    #[error("{format} cannot encode coordinate-free Full; use an owning serialization")]
    UnsupportedFullEncoding { format: &'static str },
    #[error("coordinates must be finite")]
    NonFiniteCoordinate,
    #[error("coordinate lanes must have the same length, got x={0} and {1}")]
    CoordinateLength(usize, usize),
    #[error("coordinate axes must match the builder's declared axes, got {declared:?} and {got:?}")]
    CoordinateAxesMismatch {
        declared: CoordinateAxes,
        got: CoordinateAxes,
    },
    #[error(
        "coordinate window {start}..{end} is outside the coordinate sequence of length {length}"
    )]
    CoordinateRange {
        start: usize,
        end: usize,
        length: usize,
    },
    #[error("{param} must be finite, got {value}")]
    NonFinite { param: &'static str, value: f64 },
    #[error("{0} must be a non-negative finite number, got {1}")]
    NonNegativeFinite(&'static str, f64),
    #[error("{0} must be a positive finite number, got {1}")]
    PositiveFinite(&'static str, f64),
    #[error("{message}")]
    Parameter {
        param: &'static str,
        value: f64,
        message: Box<str>,
    },
    #[error("projection failed: {0}")]
    Projection(ProjectionFailure),
    #[error("projection failed: {0}")]
    ProjectionDomain(Box<str>),
    #[error(
        "polygon rings require at least three coordinates, or four including the closing coordinate; got {0}"
    )]
    RingTooShort(usize),
    #[error("rectangle bounds must be finite and ordered min <= max")]
    InvalidRectangle,
    #[error(
        "geographic rectangle bounds must use finite longitudes and latitudes within the CRS frame, with south <= north"
    )]
    InvalidGeographicRectangle,
    #[error("non-empty linework is required")]
    EmptyLinework,
    #[error("is_convex requires a Polygon")]
    SinglePolygonRequired,
    #[error("coverage operations require Polygon or MultiPolygon rows")]
    CoveragePolygonalRequired,
    #[error(
        "{operation} requires a valid polygonal coverage (no overlaps or T-junctions); inspect coverage_invalid_edges(), repair with coverage_clean(), or use union_all()/dissolve() for arbitrary polygons"
    )]
    InvalidCoverage { operation: &'static str },
    #[error("interpolate_m measures must be finite with end_m >= start_m, got {0} and {1}")]
    InvalidMeasureRange(f64, f64),
    #[error(
        "line_substring requires start <= end, got {0} and {1}; use reverse() for a reversed sub-line"
    )]
    SubstringOrder(f64, f64),
    #[error(
        "interpolate_m would overwrite existing M ordinates; pass overwrite=True to replace them"
    )]
    MeasureOverwrite,
    /// `produced` is the prospective count or a proven lower bound on required
    /// output, saturating at `usize::MAX` when the count itself overflows.
    #[error(
        "{operation} would generate {}, exceeding the limit of {limit}; adjust {parameter}",
        generated_count(*produced)
    )]
    GeneratedOutputTooLarge {
        operation: &'static str,
        parameter: &'static str,
        produced: usize,
        limit: usize,
    },
    #[error("buffer side requires a non-negative distance (the side encodes direction)")]
    NegativeSidedBufferDistance,
    #[error("buffer side requires lineal geometry (LineString or MultiLineString)")]
    SidedBufferRequiresLineal,
    #[error("linear referencing requires a LineString or MultiLineString")]
    LineStringRequired,
    #[error("a LineString or MultiLineString is required")]
    LinealRequired,
    #[error("{operation} requires a Point")]
    PointRequired { operation: &'static str },
    #[error("split requires a Point or MultiPoint splitter")]
    PointSplitterRequired,
    #[error("a Polygon or MultiPolygon is required")]
    PolygonRequired,
    #[error("the nearest grid slot rounds outside the finite binary64 coordinate range")]
    UnrepresentableGridCoordinate,
    #[error("split_antimeridian failed: {0}")]
    AntimeridianSplitFailed(Box<str>),
    #[error(
        "split_antimeridian cannot preserve Z/M on inferred pole-closure vertices; call \
         with_coordinates(z=None, m=None) first"
    )]
    AntimeridianPoleOrdinates,
    #[error("{0}")]
    InvalidDe9imPattern(Box<str>),
    #[error("triangulation failed: {0}")]
    Triangulation(Box<str>),
    #[error("Voronoi construction failed: {0}")]
    Voronoi(Box<str>),
    #[error("exact ratio has a zero denominator")]
    ExactRatioZeroDenominator,
    #[error("exact vertex is outside the finite binary64 range")]
    ExactCoordinateOutOfRange,
    #[error(
        "exact geometry embedding failed: distinct nodes {first} and {second} round to the same coordinate"
    )]
    ExactNodeCollision { first: u32, second: u32 },
    #[error(
        "exact geometry embedding failed: unprescribed contact between emitted items {first} and {second}"
    )]
    ExactUnexpectedContact { first: usize, second: usize },
    #[error("native producer assignment does not realize a known Q-span incidence")]
    NativeRefinementMismatch,
    #[error("exact geometry embedding failed: cyclic order changed at node {node}")]
    ExactCyclicOrder { node: u32 },
    #[error("exact geometry embedding failed: global face changed at node {node}")]
    ExactGlobalFace { node: u32 },
    #[error(
        "{operation} cannot be represented in binary64: no assignment of adjacent floating-point \
         coordinates to the {constructed} constructed vertices in conflict preserves the exact \
         incidence, cyclic order and faces"
    )]
    ExactEmbeddingUnrepresentable {
        operation: &'static str,
        constructed: usize,
    },
    #[error(
        "{operation} could not certify a binary64 embedding within its search budget \
         ({evaluations} evaluations over {constructed} constructed vertices)"
    )]
    ExactEmbeddingSearchLimit {
        operation: &'static str,
        constructed: usize,
        evaluations: u64,
    },
    #[error("{operation} did not finish geographic grid reconstruction within {limit} work ticks")]
    GeographicGridWorkLimit { operation: &'static str, limit: u64 },
    #[error("Frechet distance requires a LineString or single-line MultiLineString")]
    FrechetLineStringRequired,
    #[error("{0} cannot represent Z/M; remove the unsupported ordinates explicitly first")]
    OrdinateDropped(Box<str>),
    #[error("measured linear referencing requires every vertex to carry an M ordinate")]
    MissingMeasure,
    #[error("measured linear referencing requires monotonic non-decreasing M values")]
    NonMonotonicMeasure,
    #[error("3D operation requires a Z ordinate on the input geometry")]
    MissingZ,
    #[error("{operation} requires at least one geometry")]
    EmptyGeometrySequence { operation: &'static str },
    #[error("line string requires at least two vertices (or none)")]
    LineStringTooShort,
    #[error("line string requires at least two finite coordinates")]
    UnrepairableLineString,
    #[error("multi line string has no repairable members")]
    UnrepairableMultiLineString,
    #[error("geometry repair failed: {0}")]
    RepairFailed(Box<str>),
    #[error("packed geometry exceeds the i32 offset capacity for GeoArrow list arrays")]
    OffsetCapacityExceeded,
    #[error("{operation} output could not be represented as a contained geometry{detail}")]
    UnrepresentableOutput {
        operation: &'static str,
        detail: Box<str>,
    },
    #[error("offset buffer is malformed: CSR offsets must start at 0 and be non-decreasing")]
    MalformedCsrOffsets,
    /// A serialized pickle payload violated its reconstruction contract. The
    /// Python boundary reports this as `ParseError(format="pickle")`.
    #[error("{0}")]
    PicklePayload(Box<str>),
    /// A simple-feature operation received a PostGIS curve or surface value. The caller
    /// chooses the discretization by calling `linearize()` first.
    #[error("{operation} does not support {kind}; call linearize() first")]
    CurveOrSurfaceUnsupported {
        operation: Box<str>,
        kind: &'static str,
    },
    /// A curve measured with a geodesic metric. Its arcs are drawn in the coordinate plane,
    /// so only a coordinate-unit measure or a linearization is defined.
    #[error(
        "{operation} does not support {kind} with a geodesic metric; measure in coordinate units with {call}, or call linearize() first",
        call = cartesian_call(.operation)
    )]
    CurveGeodesicUnsupported {
        operation: Box<str>,
        kind: &'static str,
    },
    /// A linear map that is not a similarity, applied to circular arcs. Only rotation,
    /// reflection, translation and uniform scaling map a circle to a circle.
    #[error(
        "{operation} would turn the circular arcs of a {kind} into ellipses; only rotation, reflection, translation and uniform scaling keep them circular; call linearize() first"
    )]
    ArcDistortion {
        operation: Box<str>,
        kind: &'static str,
    },
    #[error("{0}")]
    Invalid(Box<str>),
}

/// The Python call that measures `operation` in coordinate units. `length` and `area` are
/// properties, so their metric is selected through the module functions.
fn cartesian_call(operation: &str) -> String {
    match operation {
        "length" | "area" => format!("gm.{operation}(geom, metric='cartesian')"),
        _ => format!("{operation}(metric='cartesian')"),
    }
}

impl GeometryErrorKind {
    /// Reject a curve or surface kind at an operation boundary.
    /// A curve or surface given a spherical or chart interpretation.
    pub(crate) fn planar_only(kind: crate::geometry::GeometryKind) -> CrateError {
        Self::message(format!(
            "{} requires a planar Space; curves and surfaces are defined on the coordinate plane",
            kind.geometry_type()
        ))
    }

    /// Reject a value holding a curve or surface kind, as found by `Shape::extended_kind`,
    /// at an operation defined only on simple features.
    pub(crate) fn reject_curves(
        kind: Option<crate::geometry::GeometryKind>,
        operation: &str,
    ) -> Result<(), CrateError> {
        kind.map_or(Ok(()), |kind| Err(Self::curve_or_surface(operation, kind)))
    }

    pub(crate) fn curve_geodesic(
        operation: impl Into<Box<str>>,
        kind: crate::geometry::GeometryKind,
    ) -> CrateError {
        Self::CurveGeodesicUnsupported {
            operation: operation.into(),
            kind: kind.geometry_type(),
        }
        .into()
    }

    pub(crate) fn arc_distortion(
        operation: impl Into<Box<str>>,
        kind: crate::geometry::GeometryKind,
    ) -> CrateError {
        Self::ArcDistortion {
            operation: operation.into(),
            kind: kind.geometry_type(),
        }
        .into()
    }

    pub(crate) fn curve_or_surface(
        operation: impl Into<Box<str>>,
        kind: crate::geometry::GeometryKind,
    ) -> CrateError {
        Self::CurveOrSurfaceUnsupported {
            operation: operation.into(),
            kind: kind.geometry_type(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn projection(message: impl Into<Box<str>>) -> CrateError {
        Self::projection_failure(CrsReason::Other, message.into())
    }

    pub(crate) fn projection_failure(reason: CrsReason, message: Box<str>) -> CrateError {
        Self::Projection(ProjectionFailure { reason, message }).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn projection_domain(message: impl Into<Box<str>>) -> CrateError {
        Self::ProjectionDomain(message.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn triangulation(message: impl Into<Box<str>>) -> CrateError {
        Self::Triangulation(message.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn voronoi(message: impl Into<Box<str>>) -> CrateError {
        Self::Voronoi(message.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn repair_failed(message: impl Into<Box<str>>) -> CrateError {
        Self::RepairFailed(message.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn ordinate_dropped(operation: impl Into<Box<str>>) -> CrateError {
        Self::OrdinateDropped(operation.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn antimeridian_split_failed(message: impl Into<Box<str>>) -> CrateError {
        Self::AntimeridianSplitFailed(message.into()).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn invalid_de9im_pattern(message: impl Into<Box<str>>) -> CrateError {
        Self::InvalidDe9imPattern(message.into()).into()
    }

    pub fn finite(name: &'static str, value: f64) -> CrateError {
        Self::NonFinite { param: name, value }.into()
    }

    pub fn non_negative_finite(name: &'static str, value: f64) -> CrateError {
        Self::NonNegativeFinite(name, value).into()
    }

    pub fn positive_finite(name: &'static str, value: f64) -> CrateError {
        Self::PositiveFinite(name, value).into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn parameter(param: &'static str, value: f64, message: impl Into<Box<str>>) -> CrateError {
        Self::Parameter {
            param,
            value,
            message: message.into(),
        }
        .into()
    }

    /// Generic geometry/coordinate value error carrying a verbatim message —
    /// for invalid-input conditions that don't fit a specific variant
    /// (e.g. non-finite geodesic coordinates). Maps to the Python
    /// `InvalidGeometryError`.
    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn message(message: impl Into<Box<str>>) -> CrateError {
        Self::Invalid(message.into()).into()
    }

    /// Decode an owned native diagnostic, reusing valid UTF-8 and replacing malformed bytes.
    pub(crate) fn native_message(message: Vec<u8>) -> CrateError {
        Self::message(String::from_utf8_lossy_owned(message))
    }

    pub fn unrepresentable_output(operation: &'static str) -> CrateError {
        Self::UnrepresentableOutput {
            operation,
            detail: String::new().into_boxed_str(),
        }
        .into()
    }

    pub fn conflicting_preserved_longitudes(
        operation: &'static str,
        first: f64,
        second: f64,
    ) -> CrateError {
        Self::UnrepresentableOutput {
            operation,
            detail: format!(
                ": zero-longitude class has conflicting preserved spellings {first:?} and {second:?}"
            )
            .into(),
        }
        .into()
    }

    #[expect(
        clippy::impl_trait_in_params,
        reason = "the factory accepts any message conversion; a named generic is not part of its error API"
    )]
    pub fn pickle_payload(message: impl Into<Box<str>>) -> CrateError {
        Self::PicklePayload(message.into()).into()
    }
}

fn generated_count(produced: usize) -> String {
    if produced == usize::MAX {
        "too many items to count".to_owned()
    } else {
        format!("{produced} items")
    }
}
