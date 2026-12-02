//! Semantic values for periodic geographic coordinates.

pub(crate) mod affine_path;
pub(crate) mod angular_eval;
mod chain;
pub(crate) mod chart;
mod computed_edge;
pub(crate) mod cube_basis;
mod envelope;
mod interval;
pub(crate) mod lonlat;
mod normal_arc;
pub(crate) mod retained_exact;
pub(crate) mod spherical_angles;
mod value;
mod view;

pub(crate) use affine_path::PlanarGeographicPath;
pub(crate) use chain::ChartSpanGuard;
pub(crate) use chart::{ChartPointSite, PointSelectionChart};
pub(crate) use computed_edge::{
    ComputedEdgeIntent, ComputedLongitudeRelation, ComputedSampleOrdinates, ComputedVertexIntent,
    publish_certified_minor_chain, publish_computed_chain,
    publish_computed_chain_with_vertex_intents,
    publish_computed_chain_with_vertex_intents_and_samples,
};
pub(crate) use envelope::{GeographicSupportEnvelope, GeographicSupportProducts};
pub(crate) use interval::{CircularInterval, LongitudeWindows, union_circular_intervals};
pub(crate) use normal_arc::{
    NormalArc, NormalArcContinuation, NormalArcCrossing, NormalArcFoot, NormalArcPoint,
    NormalArcSample, NormalAxisPosition, NormalAxisSample, NormalLocalChart, NormalLocalContact,
    NormalLocalCover, ORIGINAL_CARRIER_EVALUATION_ANGLE, native_ray_coordinate_cover,
    original_carrier_coordinate_cover, source_circumcenter, source_triangle_orientation,
    stereographic_source_coordinates,
};
use thiserror::Error;
#[cfg(test)]
pub(crate) use value::source_admission_counts;
pub(crate) use value::{
    AngularFactor, CanonicalLongitude, ChartConnection, ChartPole, ChartStep, EdgeDirection,
    FullTurnPole, GeodeticPole, GeographicAxisOrientation, GeographicFrame, GeographicFrameState,
    Latitude, PeriodicAxis, QuotientVertex, RetainedChartDisplacement, RetainedLongitudeClass,
    RetainedLongitudeSite, RetainedNativeLongitude, RingTurn, SeamIdentity, TurnDirection,
    retained_native_private,
};
pub(crate) use view::{
    GeographicAdmissionError, GeographicCollectionOwners, GeographicDiagnostic, GeographicInputs,
    GeographicLocation, GeographicRing, GeographicViewError, RingDomain, RingSummary,
    ScalarGeographicView, admit_coordinates, ring_gate,
};

#[derive(Clone, Copy, Debug, Error, PartialEq)]
pub(crate) enum GeographicError {
    #[error("{name} must be a positive finite angular factor, got {value}")]
    InvalidAngularFactor { name: &'static str, value: f64 },
    #[error("{name} must be finite, got {value}")]
    NonFinite { name: &'static str, value: f64 },
    #[error("latitude {value} is outside the physical axis limits")]
    LatitudeOutOfRange { value: f64 },
    #[error("ring chart-turn count overflowed")]
    ChartTurnOverflow,
    #[error(
        "ring winds around the globe and spans the equator (latitudes {south} to {north}); the pole it bounds is ambiguous. Close it explicitly through the pole line or split it"
    )]
    AmbiguousFullTurnRing { south: f64, north: f64 },
}

#[cfg(test)]
mod tests;
