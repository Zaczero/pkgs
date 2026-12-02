//! Rational Cartesian positions with explicit world and tile frame boundaries.
//!
//! Both frames share coordinate, chord and observed-resolution arithmetic.
//! Native model points keep their existing representation; these values belong
//! only to consumers which preserve Cartesian lineage before publication.

use std::marker::PhantomData;

use super::ConversionPrecision;
use crate::crs::ResolvedMetric;
use crate::error::Result;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::source_curve::MappedIntervalProbe;
use crate::geometry::{ExactRational, GeodesicMetric as _, Point};

mod cell;
pub(super) use cell::{CartesianConstructionCell, CartesianConstructionConstraint};

/// Actual target-native Cartesian XY and units.
#[derive(Clone, Copy)]
pub(super) struct WorldFrame;

/// Continuous downward-positive tile XY, after the actual tile affine.
#[derive(Clone, Copy)]
pub(super) struct TileFrame;

/// Frame operations which differ while sharing the same Cartesian arithmetic.
pub(super) trait CartesianFrame: Clone {
    /// Coordinates in the upward-positive plane admission convention.
    fn admission_coordinates(xy: &[ExactRational; 2]) -> Result<[ExactRational; 2]>;

    /// Squared separation in the supplied positional objective's units.
    fn distance_squared(
        a: &[ExactRational; 2],
        b: &[ExactRational; 2],
        precision: &ConversionPrecision,
    ) -> Result<ExactRational>;

    /// Squared positional floor for an eight-spacing displacement. The world
    /// objective can depend on absolute position; tile distance cannot.
    fn spacing_squared(
        xy: &[ExactRational; 2],
        spacing: &[ExactRational; 2],
        precision: &ConversionPrecision,
    ) -> Result<ExactRational> {
        let delta = working_displacement(spacing)?;
        let displaced = [xy[0].try_add(&delta[0])?, xy[1].try_add(&delta[1])?];
        Self::distance_squared(xy, &displaced, precision)
    }
}

impl CartesianFrame for WorldFrame {
    fn admission_coordinates(xy: &[ExactRational; 2]) -> Result<[ExactRational; 2]> {
        Ok(xy.clone())
    }

    fn distance_squared(
        a: &[ExactRational; 2],
        b: &[ExactRational; 2],
        precision: &ConversionPrecision,
    ) -> Result<ExactRational> {
        match precision {
            ConversionPrecision::Metric {
                metric: ResolvedMetric::Planar { to_metre },
                ..
            } => {
                let scale = ExactRational::from_f64(to_metre.get());
                squared_distance(a, b)?.try_product(&scale.try_product(&scale)?)
            },
            ConversionPrecision::Metric {
                metric: ResolvedMetric::Geodesic(metric),
                ..
            } => {
                // Only the metric's existing native leaf uses scalar points.
                // These witnesses never replace the rational image geometry.
                let [a, b] = [a, b].map(|xy| -> Result<Point> {
                    Ok(Point::new_raw_xy(xy[0].round()?, xy[1].round()?))
                });
                let distance = ExactRational::from_f64(metric.segment_length(a?, b?));
                distance.try_product(&distance)
            },
            ConversionPrecision::Tile(grid) => squared_distance(
                &grid.position_exact(&a[0], &a[1])?,
                &grid.position_exact(&b[0], &b[1])?,
            ),
        }
    }
}

impl CartesianFrame for TileFrame {
    fn admission_coordinates(xy: &[ExactRational; 2]) -> Result<[ExactRational; 2]> {
        Ok([xy[0].clone(), ExactRational::zero().try_subtract(&xy[1])?])
    }

    fn distance_squared(
        a: &[ExactRational; 2],
        b: &[ExactRational; 2],
        _precision: &ConversionPrecision,
    ) -> Result<ExactRational> {
        squared_distance(a, b)
    }

    fn spacing_squared(
        _xy: &[ExactRational; 2],
        spacing: &[ExactRational; 2],
        _precision: &ConversionPrecision,
    ) -> Result<ExactRational> {
        tile_spacing_squared(spacing)
    }
}

/// One position and the independent facts from its actual coordinate evaluation.
#[derive(Clone)]
pub(super) struct CartesianPosition<Frame: CartesianFrame> {
    /// Coordinates in this type's declared frame, not publication witnesses.
    pub(super) xy: [ExactRational; 2],
    /// Actual working spacing/narrowing and independently qualified construction.
    pub(super) evaluation: CartesianEvaluation,
    /// Extra authentic directed-use observations, allocated only for shared uses.
    #[expect(
        clippy::rc_buffer,
        reason = "independent uses are appended through copy-on-write; a shared slice cannot reuse unique spare capacity"
    )]
    additional: Option<std::sync::Arc<Vec<CartesianUseObservation>>>,
    frame: PhantomData<Frame>,
}

/// One independent execution in the owning position's unchanged frame.
#[derive(Clone)]
struct CartesianUseObservation {
    xy: [ExactRational; 2],
    evaluation: CartesianEvaluation,
}

/// Target-native Cartesian coordinates, without a tile affine or axis reversal.
pub(super) type WorldPosition = CartesianPosition<WorldFrame>;

/// Downward-positive continuous coordinates belonging to the actual tile grid.
pub(super) type TilePosition = CartesianPosition<TileFrame>;

/// Working resolution is independent of the native kernel's accuracy.
#[derive(Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "native resolutions travel with every authored observation; boxing this exact pair would allocate per native sample"
)]
pub(super) enum CartesianEvaluation {
    /// Complete applicable affine lineage, without nonlinear coordinate rounding.
    Affine,
    Native {
        /// The same evaluation's spacing in this position's actual frame.
        spacing: [ExactRational; 2],
        /// Exact source geometry was narrowed for actual nonlinear execution.
        narrowed_source: bool,
        /// Provider-admitted geometry from this SAME execution, not spacing.
        construction: Option<std::sync::Arc<CartesianConstructionCell>>,
    },
}

/// Attempt-local tile facts accumulated from retained and discarded observations.
#[derive(Clone, Copy, Default)]
pub(super) struct CartesianSamplingQuality {
    /// At least one actual evaluation rounded its exact source XY before execution.
    pub(super) narrowed_source: bool,
    /// At least one observed working allowance exceeded the requested metric goal.
    pub(super) resolution_limited: bool,
}

impl CartesianSamplingQuality {
    /// Observe the actual frame's native-coordinate working allowance.
    pub(super) fn observe<Frame: CartesianFrame>(
        &mut self,
        point: &CartesianPosition<Frame>,
        tolerance: f64,
    ) -> Result<()> {
        let floor = point.working_floor_squared()?;
        self.narrowed_source |= point.source_was_narrowed();
        let goal = ExactRational::from_f64(tolerance);
        self.resolution_limited |= floor.try_cmp(&goal.try_product(&goal)?)?.is_gt();
        Ok(())
    }
}

impl<Frame: CartesianFrame> CartesianPosition<Frame> {
    /// Bind one actual observation's geometry and resolution in a named frame.
    pub(super) const fn new(xy: [ExactRational; 2], evaluation: CartesianEvaluation) -> Self {
        Self {
            xy,
            evaluation,
            additional: None,
            frame: PhantomData,
        }
    }

    /// Borrow coordinates in this position's statically named Cartesian frame.
    pub(super) const fn cartesian_coordinates(&self) -> &[ExactRational; 2] {
        &self.xy
    }

    /// Retain every observation while preserving the chosen representative.
    pub(super) fn include_geometry_use(&mut self, other: Self) {
        let Self {
            xy,
            evaluation,
            additional,
            ..
        } = other;
        let observations = std::sync::Arc::make_mut(
            self.additional
                .get_or_insert_with(|| std::sync::Arc::new(Vec::new())),
        );
        observations.push(CartesianUseObservation { xy, evaluation });
        if let Some(additional) = additional {
            observations.extend(std::sync::Arc::unwrap_or_clone(additional));
        }
    }

    /// Representative first, followed by retained independent observations.
    fn geometry_uses(&self) -> impl Iterator<Item = (&[ExactRational; 2], &CartesianEvaluation)> {
        std::iter::once((&self.xy, &self.evaluation)).chain(
            self.additional
                .iter()
                .flat_map(|uses| uses.iter().map(|use_| (&use_.xy, &use_.evaluation))),
        )
    }

    /// All actual native uses agree with this unmoved coordinate, not a bracket.
    pub(super) fn all_geometry_uses_at(&self, point: &[ExactRational; 2]) -> bool {
        self.geometry_uses().all(|(xy, _)| xy == point)
    }

    /// Complete affine lineage only when EVERY authentic use has it and agrees.
    pub(super) fn has_complete_affine_geometry(&self) -> bool {
        self.geometry_uses().all(|(xy, evaluation)| {
            matches!(evaluation, CartesianEvaluation::Affine) && *xy == self.xy
        })
    }

    /// At least one authentic source coordinate required numerical narrowing.
    pub(super) fn source_was_narrowed(&self) -> bool {
        self.geometry_uses().any(|(_, evaluation)| {
            matches!(evaluation, CartesianEvaluation::Native {
                narrowed_source: true,
                ..
            })
        })
    }

    /// EVERY independent use's cell/pin; positional tolerance grants no freedom.
    pub(super) fn construction_constraints(
        &self,
    ) -> impl Iterator<Item = CartesianConstructionConstraint<'_>> {
        self.geometry_uses()
            .map(|(xy, evaluation)| construction_constraint(xy, evaluation))
    }

    /// Squared observed working allowance in coordinate units across ALL uses.
    ///
    /// The adaptive engine's eightfold allowance is retained. This is not a
    /// permission to merge topology or a bound on nonlinear kernel error.
    pub(super) fn working_floor_squared(&self) -> Result<ExactRational> {
        let mut maximum = ExactRational::zero();
        for (_, evaluation) in self.geometry_uses() {
            let allowance = evaluation_floor_squared(evaluation)?;
            if allowance.try_cmp(&maximum)?.is_gt() {
                maximum = allowance;
            }
        }
        Ok(maximum)
    }
}

fn construction_constraint<'a>(
    xy: &'a [ExactRational; 2],
    evaluation: &'a CartesianEvaluation,
) -> CartesianConstructionConstraint<'a> {
    match evaluation {
        CartesianEvaluation::Affine => CartesianConstructionConstraint::Pinned(xy),
        CartesianEvaluation::Native {
            construction: Some(cell),
            ..
        } => CartesianConstructionConstraint::Cell(cell),
        CartesianEvaluation::Native {
            construction: None, ..
        } => CartesianConstructionConstraint::Unavailable,
    }
}

fn evaluation_floor_squared(evaluation: &CartesianEvaluation) -> Result<ExactRational> {
    match evaluation {
        CartesianEvaluation::Affine => Ok(ExactRational::zero()),
        CartesianEvaluation::Native { spacing, .. } => {
            squared_length(spacing)?.try_product(&ExactRational::from_f64(64.0))
        },
    }
}

impl WorldPosition {
    /// Actual target-native XY, before any scalar comparison publication.
    pub(super) const fn world_coordinates(&self) -> &[ExactRational; 2] {
        &self.xy
    }
}

impl TilePosition {
    /// Continuous downward-positive tile XY, before integer clipping/routing.
    pub(super) const fn tile_coordinates(&self) -> &[ExactRational; 2] {
        &self.xy
    }
}

/// Squared Euclidean length without absolute-coordinate narrowing.
pub(super) fn squared_length(delta: &[ExactRational; 2]) -> Result<ExactRational> {
    delta[0]
        .try_product(&delta[0])?
        .try_add(&delta[1].try_product(&delta[1])?)
}

fn squared_distance(a: &[ExactRational; 2], b: &[ExactRational; 2]) -> Result<ExactRational> {
    squared_length(&[a[0].try_subtract(&b[0])?, a[1].try_subtract(&b[1])?])
}

fn tile_spacing_squared(spacing: &[ExactRational; 2]) -> Result<ExactRational> {
    squared_length(&working_displacement(spacing)?)
}

fn working_displacement(spacing: &[ExactRational; 2]) -> Result<[ExactRational; 2]> {
    let scale = ExactRational::from_f64(8.0);
    Ok([
        spacing[0].try_product(&scale)?,
        spacing[1].try_product(&scale)?,
    ])
}

/// Assess a chord in one explicit Cartesian frame through the shared estimator.
///
/// Geometric order and projection remain rational. The caller supplies the
/// positional metric; observation spacing never becomes a kernel certificate.
pub(super) fn probe_fits<Frame: CartesianFrame>(
    probe: &MappedIntervalProbe<'_, CartesianPosition<Frame>>,
    tolerance: f64,
    mut distance_squared: impl FnMut(&[ExactRational; 2], &[ExactRational; 2]) -> Result<ExactRational>,
    mut spacing_squared: impl FnMut(&[ExactRational; 2], &[ExactRational; 2]) -> Result<ExactRational>,
) -> Result<bool> {
    let half = ExactRational::from_f64(tolerance).try_product(&ExactRational::from_f64(0.5))?;
    let mut bound = half.try_product(&half)?;
    for point in [probe.ends[0], probe.interior[1], probe.ends[1]] {
        for (xy, evaluation) in point.geometry_uses() {
            if let CartesianEvaluation::Native { spacing, .. } = evaluation {
                let floor = spacing_squared(xy, spacing)?;
                if floor.try_cmp(&bound)?.is_gt() {
                    bound = floor;
                }
            }
        }
    }
    let ends = probe.ends.map(|point| point.xy.clone());
    let mut previous = ExactRational::zero();
    for point in probe.interior {
        let parameter = project_rational_segment(&ends, &point.xy)?;
        if parameter.try_cmp(&previous)?.is_lt() {
            return Ok(false);
        }
        previous = parameter;
        let expected = interpolate_rational_segment(&ends, &previous)?;
        if distance_squared(&point.xy, &expected)?
            .try_cmp(&bound)?
            .is_gt()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Assess tile-coordinate residuals without introducing a metric frame.
#[cfg(test)]
pub(super) fn tile_probe_fits(
    probe: &MappedIntervalProbe<'_, TilePosition>,
    tolerance: f64,
) -> Result<bool> {
    probe_fits(probe, tolerance, squared_distance, |_, spacing| {
        tile_spacing_squared(spacing)
    })
}
