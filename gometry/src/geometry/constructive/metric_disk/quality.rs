//! Positional quality shared by disk consumers, expressed relative to a retained scale.

use super::radius::DiskRadius;
use crate::error::Result;
use crate::geometry::{
    GeometryErrorKind, Point, ProposalCapacity, TopologyDomain, approximate_mapped_interval_xy,
};

/// Which side of the retained closed disk a polygonal realization must occupy.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DiskPolicy {
    /// Every emitted point and edge remains in the disk.
    Inscribed,
    /// The emitted region contains the disk.
    Enclosing,
}

/// An admitted absolute target or the consumer's automatic sagitta target.
#[derive(Clone, Copy, Debug)]
pub(crate) enum DiskAccuracy {
    /// Automatic buffer quality, relative to its requested radius.
    Buffer,
    /// Automatic Circle quality, relative to its boundary scale.
    Circle,
    /// Nonnegative tolerance in the active operation's distance units.
    Absolute(f64),
}

impl DiskAccuracy {
    /// Admit the scalar public tolerance once, preserving automatic quality.
    pub(crate) fn new(tolerance: Option<f64>, circle: bool) -> Result<Self> {
        match tolerance {
            Some(value) if !value.is_finite() || value < 0.0 => {
                Err(GeometryErrorKind::NonNegativeFinite("tolerance", value).into())
            },
            Some(value) => Ok(Self::Absolute(value)),
            None if circle => Ok(Self::Circle),
            None => Ok(Self::Buffer),
        }
    }

    /// Relative target in a unit boundary frame, without narrowing the radius.
    ///
    /// `active_scale` converts retained-radius units into the public tolerance
    /// units. `boundary_scale` is the local boundary radius, which can be much
    /// smaller than a nearly Full geographic disk's radius.
    pub(super) fn relative(
        self,
        radius: DiskRadius,
        boundary_scale: DiskRadius,
        active_scale: f64,
    ) -> Result<f64> {
        Ok(match self {
            Self::Buffer => {
                (1.0 - (std::f64::consts::PI / 32.0).cos()) * radius.ratio(boundary_scale)
            },
            Self::Circle => 1.0 - (std::f64::consts::PI / 64.0).cos(),
            Self::Absolute(value) => DiskRadius::from_parts(value, 0)?
                .quotient(active_scale)?
                .ratio(boundary_scale),
        })
    }

    /// Target in retained-radius units, rounded only after unit conversion.
    pub(in crate::geometry::constructive) fn native_tolerance(
        self,
        radius: DiskRadius,
        boundary_scale: DiskRadius,
        active_scale: f64,
    ) -> Result<f64> {
        self.working_tolerance(radius, boundary_scale, active_scale, 1.0)
    }

    /// Target after scale-safe conversion into an operation-local working metric.
    pub(super) fn working_tolerance(
        self,
        radius: DiskRadius,
        boundary_scale: DiskRadius,
        active_scale: f64,
        working_scale: f64,
    ) -> Result<f64> {
        let target = match self {
            Self::Buffer => radius.product(1.0 - (std::f64::consts::PI / 32.0).cos())?,
            Self::Circle => boundary_scale.product(1.0 - (std::f64::consts::PI / 64.0).cos())?,
            Self::Absolute(value) => DiskRadius::from_parts(value, 0)?.quotient(active_scale)?,
        };
        Ok(target.scaled(working_scale).min(f64::MAX))
    }
}

/// Tighten mandatory geometric work at the construction scale, independently of
/// an arbitrarily loose optional positional request. Zero has no finer target.
/// Both inputs are nonnegative distances in the same working units.
pub(in crate::geometry::constructive) fn finer_target(target: f64, scale: f64) -> Option<f64> {
    let next = target.min(scale) * 0.25;
    (next < target).then_some(next)
}

/// Complete ordered metric-circle samples, including their closing endpoint.
///
/// The common mapped-interval estimator owns refinement and its practical
/// zero-tolerance plateau. Reserve all quadrant endpoints and closure before
/// optional samples; charge only the actual subsequently realized ring.
pub(super) struct CircleSamples {
    /// Increasing turn fractions and XY samples, including the closing point.
    pub(super) points: Vec<(f64, Point)>,
    /// Optional refinement reached the common numerical/work/publication limit.
    pub(super) plateau: bool,
}

/// Sample one complete circle with future base endpoints reserved.
pub(super) fn circle_samples(
    target: TopologyDomain,
    tolerance: f64,
    mut sample: impl FnMut(f64) -> Result<Point>,
    distance: impl Fn(Point, Point) -> f64,
    capacity: ProposalCapacity<'_>,
) -> Result<CircleSamples> {
    // A positive polygon needs three distinct sites and closure. Quadrant
    // proof samples can coalesce before actual publication.
    capacity.check_additional(4)?;
    let mut result = Vec::new();
    let mut plateau = false;
    let knots: &[f64] = if capacity.remaining() == 4 {
        &[0.0, 1.0 / 3.0, 2.0 / 3.0, 1.0]
    } else {
        &[0.0, 0.25, 0.5, 0.75, 1.0]
    };
    plateau |= knots.len() == 4;
    for (interval_index, pair) in knots.array_windows::<2>().enumerate() {
        let [lower, upper] = *pair;
        let mandatory = result
            .len()
            .saturating_add(knots.len().wrapping_sub(1).saturating_sub(interval_index))
            .saturating_add(usize::from(result.is_empty()));
        let optional = capacity.remaining().saturating_sub(mandatory);
        let interval = approximate_mapped_interval_xy(
            [lower, upper],
            target,
            tolerance,
            optional,
            &mut sample,
            &distance,
        )?;
        plateau |= interval.plateau;
        result.extend(
            interval
                .samples
                .into_iter()
                .skip(usize::from(!result.is_empty()))
                .map(|sample| (sample.parameter, sample.point)),
        );
    }
    Ok(CircleSamples {
        points: result,
        plateau,
    })
}

/// East/north direction with exact cardinal samples.
pub(super) fn unit_direction(parameter: f64) -> Point {
    let (sin, cos) = crate::crs::sincos_degrees(parameter * 360.0, 0.0);
    Point::new_raw_xy(cos, sin)
}
