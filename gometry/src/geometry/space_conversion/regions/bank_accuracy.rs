//! Positioning bounds for source-bank limits in the actual publication frame.
//!
//! Native cell enclosures and source brackets do not become a working floor.
//! The controller compares their image uncertainty with the requested objective;
//! tile extrema pass through the actual grid affine before absolute narrowing.

use super::ConversionPrecision;
use crate::crs::{ForwardGridCell, ResolvedMetric};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{ExactRational, TileGrid};

/// Bound one approach's error against its conditional one-sided image enclosure.
///
/// `position` uses the image's admission coordinates: native world XY, or
/// continuous `(tile X, -tile Y)`. The caller supplies a cell covering the SAME
/// named source bracket and actual bank. An unavailable enclosure remains
/// unresolved; it neither admits a bank nor proves positional impossibility.
pub(super) fn squared_error(
    position: &[ExactRational; 2],
    cell: &ForwardGridCell,
    precision: &ConversionPrecision,
    native_world: bool,
) -> Result<Option<ExactRational>> {
    enclosed_squared_error(
        position,
        cell.image,
        cell.conditioned_corners(),
        precision,
        native_world,
    )
}

/// Measure authentic native and represented-world envelopes in one output frame.
///
/// Both envelopes cover the same complete one-sided source bracket. The
/// represented envelope covers every non-native positioning family the actual
/// sampler can publish; it is not a CORE observation or an affine map loan.
pub(super) fn enclosed_squared_error(
    position: &[ExactRational; 2],
    native: Option<[Interval; 2]>,
    represented: Option<&[[ExactRational; 2]; 4]>,
    precision: &ConversionPrecision,
    native_world: bool,
) -> Result<Option<ExactRational>> {
    let native = native.map(native_corners);
    match precision {
        ConversionPrecision::Tile(grid) => {
            let Some(corners) = represented else {
                return Ok(None);
            };
            let Some(native) = native else {
                return Ok(None);
            };
            // The existing raw sampler may fall back before execution when a
            // source recipe needs narrowing. Until that owner qualifies an
            // always-raw path, retain BOTH possible represented output families.
            let exact_error = tile_squared_error(position, corners, grid)?;
            let native_error = tile_squared_error(position, &native, grid)?;
            Ok(Some(if native_error.try_cmp(&exact_error)?.is_gt() {
                native_error
            } else {
                exact_error
            }))
        },
        ConversionPrecision::Metric { metric, .. } => {
            let Some(native) = native else {
                return Ok(None);
            };
            let conditioned = if native_world {
                None
            } else {
                let Some(corners) = represented else {
                    return Ok(None);
                };
                Some(corners)
            };
            let corners = native.iter().chain(conditioned.into_iter().flatten());
            match metric {
                ResolvedMetric::Planar { to_metre } => {
                    let scale = ExactRational::from_f64(to_metre.get());
                    max_squared_error(position, corners)?
                        .try_product(&scale)?
                        .try_product(&scale)
                        .map(Some)
                },
                ResolvedMetric::Geodesic(metric) => {
                    let deltas = max_coordinate_deltas(position, corners)?;
                    let angle = deltas[0]
                        .try_product(&ExactRational::from_f64(
                            metric.frame.longitude().radians_per_unit(),
                        ))?
                        .try_add(&deltas[1].try_product(&ExactRational::from_f64(
                            metric.frame.latitude_radians_per_unit(),
                        ))?)?;
                    // A meridian/parallel path bounds normal-sphere separation;
                    // the metric owner transports it to its selected surface.
                    let diameter = std::f64::consts::PI.next_up();
                    let angle = if angle.try_cmp(&ExactRational::from_f64(diameter))?.is_gt() {
                        diameter
                    } else {
                        angle.outward_bounds()?.1
                    };
                    let error = metric.normal_displacement_upper(angle);
                    if error.is_finite() {
                        let error = ExactRational::from_f64(error);
                        error.try_product(&error).map(Some)
                    } else {
                        Ok(None)
                    }
                },
            }
        },
    }
}

/// Exact corners of a finite native-output rectangle, without new positioning.
pub(super) fn native_corners(bounds: [Interval; 2]) -> [[ExactRational; 2]; 4] {
    [
        [bounds[0].lower(), bounds[1].lower()],
        [bounds[0].upper(), bounds[1].lower()],
        [bounds[0].upper(), bounds[1].upper()],
        [bounds[0].lower(), bounds[1].upper()],
    ]
    .map(|point| point.map(ExactRational::from_f64))
}

/// Compose the actual tile affine before reducing the enclosure to an error.
fn tile_squared_error(
    position: &[ExactRational; 2],
    world: &[[ExactRational; 2]; 4],
    grid: &TileGrid,
) -> Result<ExactRational> {
    let mut tile = world
        .each_ref()
        .map(|_| std::array::from_fn(|_| ExactRational::zero()));
    for (output, input) in tile.iter_mut().zip(world) {
        let [x, y] = grid.position_exact(&input[0], &input[1])?;
        *output = [x, ExactRational::zero().try_subtract(&y)?];
    }
    max_squared_error(position, &tile)
}

/// Euclidean norm is convex, so a parallelogram's maximum occurs at an extreme.
fn max_squared_error<'a>(
    position: &[ExactRational; 2],
    corners: impl IntoIterator<Item = &'a [ExactRational; 2]>,
) -> Result<ExactRational> {
    let mut maximum = ExactRational::zero();
    for corner in corners {
        let [x, y] = [
            corner[0].try_subtract(&position[0])?,
            corner[1].try_subtract(&position[1])?,
        ];
        let squared = x.try_product(&x)?.try_add(&y.try_product(&y)?)?;
        if squared.try_cmp(&maximum)?.is_gt() {
            maximum = squared;
        }
    }
    Ok(maximum)
}

/// Componentwise displacement maxima for an enclosing meridian/parallel path.
fn max_coordinate_deltas<'a>(
    position: &[ExactRational; 2],
    corners: impl IntoIterator<Item = &'a [ExactRational; 2]>,
) -> Result<[ExactRational; 2]> {
    let mut maximum = [ExactRational::zero(), ExactRational::zero()];
    for corner in corners {
        for ((maximum, corner), position) in maximum.iter_mut().zip(corner).zip(position) {
            let delta = corner.try_subtract(position)?;
            let delta = if delta.try_cmp(&ExactRational::zero())?.is_lt() {
                ExactRational::zero().try_subtract(&delta)?
            } else {
                delta
            };
            if delta.try_cmp(maximum)?.is_gt() {
                *maximum = delta;
            }
        }
    }
    Ok(maximum)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tile_bank_enclosures_remove_large_world_origins_before_error_measurement() {
        let origin = ExactRational::from_f64(1e20);
        let dx = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(1000.0))
            .unwrap();
        let dy = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(1_000_000.0))
            .unwrap();
        let negative_y = ExactRational::zero().try_subtract(&dy).unwrap();
        let corners = [
            [origin.try_subtract(&dx).unwrap(), negative_y.clone()],
            [origin.try_add(&dx).unwrap(), negative_y],
            [origin.try_add(&dx).unwrap(), dy.clone()],
            [origin.try_subtract(&dx).unwrap(), dy.clone()],
        ];
        let west = 1e20_f64;
        let grid = TileGrid::custom([west, -1.0, west.next_up(), 1.0], 1 << 14).unwrap();
        let [x, y] = grid
            .position_exact(&origin, &ExactRational::zero())
            .unwrap();
        let position = [x, ExactRational::zero().try_subtract(&y).unwrap()];
        let squared = tile_squared_error(&position, &corners, &grid).unwrap();
        let y_error = dy.try_product(&ExactRational::from_f64(8192.0)).unwrap();
        let expected = dx
            .try_product(&dx)
            .unwrap()
            .try_add(&y_error.try_product(&y_error).unwrap())
            .unwrap();
        assert_eq!(squared, expected);
        assert!(
            squared
                .try_cmp(&ExactRational::from_f64(0.01))
                .unwrap()
                .is_lt(),
            "the actual enclosure is finer than 0.1 tile units",
        );
        for corner in corners {
            assert_eq!(corner[0].round().unwrap(), 1e20);
        }
    }
}
