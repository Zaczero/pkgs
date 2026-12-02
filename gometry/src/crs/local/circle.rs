//! Retained circle values and their shared measurement interpretation.

use crate::error::Result;
use crate::geometry::space::Space;

mod value;
pub(crate) use value::{SolvedCircle, SolvedCircleStateV1};

/// Serialized selected surface, independent of mutable CRS-provider state.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum CircleMetricStateV1 {
    /// Cartesian metric and effective output units.
    Planar {
        /// Binary64 bits of the active native-to-output distance scale.
        scale_bits: u64,
        /// Whether the active output unit is metres.
        metres: bool,
    },
    /// Resolved geographic surface and its original angular frame.
    Geographic {
        /// Binary64 bits of the measuring surface's semi-major axis in metres.
        semi_major_bits: u64,
        /// Binary64 bits of the measuring ellipsoid's flattening.
        flattening_bits: u64,
        /// Source angular axes and prime-meridian interpretation.
        frame: crate::geographic::GeographicFrameState,
        /// Whether the source measurement explicitly selected a sphere.
        sphere_selected: bool,
    },
}

/// Shared retained measurement interpretation of a circle or array.
#[derive(serde::Deserialize, serde::Serialize)]
pub(crate) struct CircleContextStateV1 {
    /// Surface and unit data restored independently of later CRS selection.
    metric: CircleMetricStateV1,
}

impl From<&CircleContext> for CircleContextStateV1 {
    fn from(context: &CircleContext) -> Self {
        let metric = match &context.metric {
            crate::crs::ResolvedMetric::Planar { to_metre } => CircleMetricStateV1::Planar {
                scale_bits: to_metre.get().to_bits(),
                metres: context.unit == Some(crate::DistanceUnit::Meters),
            },
            crate::crs::ResolvedMetric::Geodesic(metric) => CircleMetricStateV1::Geographic {
                semi_major_bits: metric.geodesic.a.to_bits(),
                flattening_bits: metric.geodesic.f.to_bits(),
                frame: metric.frame.into(),
                sphere_selected: metric.sphere.is_some(),
            },
        };
        Self { metric }
    }
}

impl CircleContextStateV1 {
    /// Restore the stored surface and complete Space without metric selection.
    pub(crate) fn restore(self, space: Space) -> Result<CircleContext> {
        let (metric, unit) = match self.metric {
            CircleMetricStateV1::Planar { scale_bits, metres } => (
                crate::crs::ResolvedMetric::retained_planar(f64::from_bits(scale_bits)),
                metres.then_some(crate::DistanceUnit::Meters),
            ),
            CircleMetricStateV1::Geographic {
                semi_major_bits,
                flattening_bits,
                frame,
                sphere_selected,
            } => {
                let crs = space
                    .crs_str()
                    .expect("a retained geographic circle has its source CRS");
                let sphere = sphere_selected
                    .then(|| crate::crs::SphereRadius::from_retained_bits(semi_major_bits));
                (
                    crate::crs::ResolvedMetric::Geodesic(
                        crate::crs::GeodesicMetric::from_retained(
                            crs,
                            frame.restore(),
                            f64::from_bits(semi_major_bits),
                            f64::from_bits(flattening_bits),
                            sphere,
                        )?,
                    ),
                    Some(crate::DistanceUnit::Meters),
                )
            },
        };
        Ok(CircleContext {
            space,
            metric,
            unit,
        })
    }
}

/// Shared interpretation and resolved measuring surface of retained circles.
pub(crate) struct CircleContext {
    /// Complete source interpretation carried by every realized result.
    pub(crate) space: Space,
    /// Measuring surface resolved once for all rows.
    pub(crate) metric: crate::crs::ResolvedMetric,
    /// Radius units, with physical radii always reported in metres.
    pub(crate) unit: Option<crate::DistanceUnit>,
}

impl CircleContext {
    /// Retain an operation-resolved surface before publishing any rows.
    pub(crate) fn from_resolved(
        space: &Space,
        metric: &crate::crs::ResolvedMetric,
        unit: Option<crate::DistanceUnit>,
    ) -> Result<Self> {
        let unit = match metric {
            crate::crs::ResolvedMetric::Geodesic(metric) => {
                metric.ensure_measuring_surface()?;
                Some(crate::DistanceUnit::Meters)
            },
            crate::crs::ResolvedMetric::Planar { .. } => unit,
        };
        Ok(Self {
            space: space.clone(),
            metric: metric.clone(),
            unit,
        })
    }

    /// The public selector, with an authalic sphere resolved to its radius.
    pub(crate) const fn selection(&self) -> crate::crs::MetricSelection {
        match &self.metric {
            crate::crs::ResolvedMetric::Planar { .. } => crate::crs::MetricSelection::Cartesian,
            crate::crs::ResolvedMetric::Geodesic(metric) => match metric.sphere {
                Some(radius) => crate::crs::MetricSelection::Sphere(Some(radius)),
                None => crate::crs::MetricSelection::Default,
            },
        }
    }

    /// Compare the complete retained interpretation, not a transient provider.
    pub(crate) fn same_interpretation(&self, other: &Self) -> bool {
        if self.space != other.space || self.unit != other.unit {
            return false;
        }
        match (&self.metric, &other.metric) {
            (
                crate::crs::ResolvedMetric::Planar { to_metre: left },
                crate::crs::ResolvedMetric::Planar { to_metre: right },
            ) => left.get().to_bits() == right.get().to_bits(),
            (
                crate::crs::ResolvedMetric::Geodesic(left),
                crate::crs::ResolvedMetric::Geodesic(right),
            ) => {
                left.geodesic.a.to_bits() == right.geodesic.a.to_bits()
                    && left.geodesic.f.abs().to_bits() == right.geodesic.f.abs().to_bits()
                    && left.sphere == right.sphere
                    && left.frame == right.frame
            },
            (
                crate::crs::ResolvedMetric::Planar { .. },
                crate::crs::ResolvedMetric::Geodesic(_),
            )
            | (
                crate::crs::ResolvedMetric::Geodesic(_),
                crate::crs::ResolvedMetric::Planar { .. },
            ) => false,
        }
    }
}
