//! Latitude-invariant selected Chart support and its metric morphology.
//!
//! One native source query supplies actual areal boundaries and a polar seed.
//! Closed areal boundaries, complete residual parallels and isolated poles
//! reduce to native latitude intervals. They own dilation and regularized
//! erosion without approximating an intermediate outline.

use super::super::metric_disk::{DiskRadius, GeographicTravel};
use super::stroke::GeographicBufferOptions;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::space::GeometryModel;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    BufferCapStyle, BufferJoinStyle, ExactDyadic, ExactRational, ExpansionBudget,
    GeodesicMetric as _, Loc, NativeChartQuery, Point, Polygon, Ring, Shape,
    polygon_parts_to_shape, same_topological_coordinate,
};

/// Realize latitude-invariant selected Chart support on its selected surface.
///
/// Residual lines use this reduction for round neighborhoods; styles requiring
/// original endpoint or corner images remain with their composing owner.
pub(super) fn buffer(
    query: &NativeChartQuery<'_>,
    metric: &GeodesicMetric,
    options: &GeographicBufferOptions,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if query.is_full() {
        return Ok(Some(Shape::Polygon(Polygon::full())));
    }
    let erosion = options.distance < 0.0;
    if erosion && !query.has_area() {
        return Ok(Some(Shape::empty_polygon()));
    }
    if !erosion
        && query.curves().iter().any(|curve| !curve.areal)
        && (!matches!(options.cap, BufferCapStyle::Round)
            || !matches!(options.join, BufferJoinStyle::Round))
    {
        return Ok(None);
    }
    let Some(intervals) = latitude_intervals(query, erosion)? else {
        return Ok(None);
    };
    let distance = options.distance.abs();
    let intervals = if metric.spherical_radius().is_some() {
        let native = ExactRational::new(
            ExactDyadic::from_f64(distance),
            ExactDyadic::from_f64(metric.geodesic.a).try_product(&ExactDyadic::from_f64(
                metric.frame.latitude_radians_per_unit(),
            ))?,
        )?;
        morph_intervals(
            &intervals,
            metric.frame.pole(),
            erosion,
            |latitude, increasing| {
                shifted_latitude(latitude, increasing, &native, metric.frame.pole())
            },
        )?
    } else {
        let radius = DiskRadius::from_parts(distance, 0)?.quotient(metric.geodesic.a)?;
        let working = metric.unit_surface();
        let travel = GeographicTravel::new(&working, GeometryModel::Chart, budget.operation());
        morph_intervals(
            &intervals,
            metric.frame.pole(),
            erosion,
            |latitude, increasing| {
                oblate_shift_latitude(latitude, increasing, distance, metric, radius, &travel)
            },
        )?
    };
    publish(&intervals, metric.frame, budget).map(Some)
}

/// Move a parallel meridionally, saturating at its target pole.
fn oblate_shift_latitude(
    latitude: f64,
    increasing: bool,
    distance: f64,
    metric: &GeodesicMetric,
    radius: DiskRadius,
    travel: &GeographicTravel<'_>,
) -> Result<f64> {
    let pole = if increasing {
        metric.frame.pole()
    } else {
        -metric.frame.pole()
    };
    let center = Point::new_raw_xy(0.0, latitude);
    if let Some(latitude) =
        travel.polar_meridian_toward_pole(center, radius, distance, metric.geodesic.a, pole)?
    {
        return Ok(latitude);
    }
    // Every path to the pole has at least its meridional length. Compare
    // before ordinary direct travel can wrap around it.
    if distance >= metric.segment_length(center, Point::new_raw_xy(0.0, pole)) {
        return Ok(pole);
    }
    let north = metric.frame.latitude_orientation_sign() * if increasing { 1.0 } else { -1.0 };
    travel
        .at(center, radius, Point::new_raw_xy(0.0, north))
        .map(|point| point.y)
}

/// Retain the finite radius/unit ratio through cancellation into the final coordinate.
///
/// Rounding the displacement alone can erase a surviving near-zero latitude
/// even though both final boundary coordinates remain representable. Pole
/// saturation precedes rounding, including ratios beyond binary64 display range.
/// The arithmetic preserves the stored binary64 descriptors, not a transcendental
/// certificate for their angular-unit definition.
fn shifted_latitude(
    latitude: f64,
    increasing: bool,
    displacement: &ExactRational,
    pole: f64,
) -> Result<f64> {
    let source = ExactRational::from_f64(latitude);
    let point = if increasing {
        source.try_add(displacement)?
    } else {
        source.try_subtract(displacement)?
    };
    let pole = if increasing { pole } else { -pole };
    let comparison = point.try_cmp(&ExactRational::from_f64(pole))?;
    if (increasing && !comparison.is_lt()) || (!increasing && !comparison.is_gt()) {
        Ok(pole)
    } else {
        point.round()
    }
}

/// Recover selected intervals without probing an unrepresentable midpoint.
///
/// A Boolean areal boundary flips selection at each distinct parallel. Its
/// actual native pole seed determines which background is selected, including
/// large caps and holes. Positive neighborhoods also retain complete residual
/// parallels and isolated poles as zero-width intervals.
fn latitude_intervals(
    source: &NativeChartQuery<'_>,
    erosion: bool,
) -> Result<Option<Vec<[f64; 2]>>> {
    let pole = source.frame().pole();
    let mut levels = Vec::with_capacity(source.curves().len());
    for curve in source.curves().iter().filter(|curve| curve.areal) {
        let [first, last] = curve.points;
        if !same_topological_coordinate(first.y, last.y) {
            return Ok(None);
        }
        if first.y.abs() < pole {
            levels.push(first.y);
        }
    }
    if levels.is_empty() && source.has_area() {
        return Ok(None);
    }
    levels.sort_unstable_by(f64::total_cmp);
    levels.dedup_by(|first, last| same_topological_coordinate(*first, *last));
    let mut inside = match source.area_location(Point::new_raw_xy(0.0, -pole))? {
        Loc::Interior => true,
        Loc::Exterior => false,
        Loc::Boundary => return Ok(None),
    };
    let mut intervals = Vec::with_capacity(levels.len().saturating_add(1) / 2);
    let mut previous = -pole;
    for level in levels.into_iter().chain(std::iter::once(pole)) {
        if inside && previous < level {
            intervals.push([previous, level]);
        }
        previous = level;
        inside = !inside;
    }
    if !erosion {
        let Some(residual) = residual_latitudes(source)? else {
            return Ok(None);
        };
        intervals.extend(residual.into_iter().map(|latitude| [latitude, latitude]));
        intervals.sort_unstable_by(|first, last| {
            first[0]
                .total_cmp(&last[0])
                .then(first[1].total_cmp(&last[1]))
        });
    }
    Ok(Some(intervals))
}

/// Complete periodic coverage, retaining native bank offsets through gap tests.
///
/// Endpoint coincidence alone does not establish a full parallel. Union every
/// selected residual span at its latitude in one period; even a one-cell gap
/// requests the general source owner. A pole is already longitude-invariant.
fn residual_latitudes(source: &NativeChartQuery<'_>) -> Result<Option<Vec<f64>>> {
    let frame = source.frame();
    let pole = frame.pole();
    let period = ExactDyadic::from_f64(frame.longitude().period());
    let west = ExactDyadic::from_f64(-frame.longitude().half_period());
    let east = ExactDyadic::from_f64(frame.longitude().half_period());
    let mut latitudes = Vec::with_capacity(source.isolated_points().len());
    for point in source.isolated_points() {
        if !same_topological_coordinate(point.y.abs(), pole) {
            return Ok(None);
        }
        latitudes.push(point.y);
    }
    let mut pieces = Vec::new();
    for curve in source.curves().iter().filter(|curve| !curve.areal) {
        let [first, last] = curve.points;
        if !same_topological_coordinate(first.y, last.y) {
            return Ok(None);
        }
        if same_topological_coordinate(first.y.abs(), pole) {
            latitudes.push(first.y);
            continue;
        }
        // Native ports store canonical longitude plus a symbolic period count.
        // Removing a common count preserves the interval and leaves its lower
        // endpoint in the canonical bank when it spans less than one period.
        let common = curve.turns[0].min(curve.turns[1]);
        let [lower, upper] =
            [(first.x, curve.turns[0]), (last.x, curve.turns[1])].map(|(longitude, turns)| {
                ExactDyadic::from_f64(longitude).try_add(period.try_product(
                    &ExactDyadic::from_i64(i64::from(turns.wrapping_sub(common))),
                )?)
            });
        let mut lower = lower?;
        let mut upper = upper?;
        if lower.cmp(&upper).is_gt() {
            std::mem::swap(&mut lower, &mut upper);
        }
        if !upper.try_subtract_ref(&lower)?.cmp(&period).is_lt() {
            pieces.push((first.y, [west.clone(), east.clone()]));
        } else if upper.cmp(&east).is_gt() {
            pieces.push((first.y, [lower, east.clone()]));
            pieces.push((first.y, [west.clone(), upper.try_subtract_ref(&period)?]));
        } else {
            pieces.push((first.y, [lower, upper]));
        }
    }
    pieces.sort_unstable_by(|(first_y, first), (last_y, last)| {
        first_y
            .total_cmp(last_y)
            .then_with(|| first[0].cmp(&last[0]))
    });
    let mut remaining = pieces.as_slice();
    while let Some((latitude, _)) = remaining.first() {
        let count = remaining.partition_point(|(y, _)| same_topological_coordinate(*y, *latitude));
        let (parallel, rest) = remaining.split_at(count);
        let mut covered = &west;
        for (_, [lower, upper]) in parallel {
            if lower.cmp(covered).is_gt() {
                return Ok(None);
            }
            if upper.cmp(covered).is_gt() {
                covered = upper;
            }
        }
        if covered.cmp(&east).is_lt() {
            return Ok(None);
        }
        latitudes.push(*latitude);
        remaining = rest;
    }
    Ok(Some(latitudes))
}

/// Move actual boundary levels; a pole in the selected interior is not a boundary.
///
/// Native final-coordinate arithmetic determines representability. A common
/// output latitude cell has no areal interior and is regularized away; positional
/// tolerance never becomes a merging or collapse threshold.
fn morph_intervals(
    intervals: &[[f64; 2]],
    pole: f64,
    erosion: bool,
    mut shift: impl FnMut(f64, bool) -> Result<f64>,
) -> Result<Vec<[f64; 2]>> {
    let mut output: Vec<[f64; 2]> = Vec::with_capacity(intervals.len());
    for &[lower, upper] in intervals {
        let lower = if same_topological_coordinate(lower, -pole) {
            -pole
        } else {
            shift(lower, erosion)?.clamp(-pole, pole)
        };
        let upper = if same_topological_coordinate(upper, pole) {
            pole
        } else {
            shift(upper, !erosion)?.clamp(-pole, pole)
        };
        if lower >= upper {
            continue;
        }
        if let Some(last) = output.last_mut()
            && lower <= last[1]
        {
            last[1] = last[1].max(upper);
        } else {
            output.push([lower, upper]);
        }
    }
    Ok(output)
}

/// Actual parallel boundaries of a nonempty latitude interval, excluding poles.
#[derive(Clone, Copy)]
enum Perimeter {
    Full,
    SouthCap { upper: f64 },
    NorthCap { lower: f64 },
    Band { lower: f64, upper: f64 },
}

impl Perimeter {
    const fn at([lower, upper]: [f64; 2], pole: f64) -> Self {
        match (
            same_topological_coordinate(lower, -pole),
            same_topological_coordinate(upper, pole),
        ) {
            (true, true) => Self::Full,
            (true, false) => Self::SouthCap { upper },
            (false, true) => Self::NorthCap { lower },
            (false, false) => Self::Band { lower, upper },
        }
    }

    const fn ring_count(self) -> usize {
        match self {
            Self::Full => 0,
            Self::SouthCap { .. } | Self::NorthCap { .. } => 1,
            Self::Band { .. } => 2,
        }
    }

    /// Preserve the selected Chart interior when the upper parallel is the shell.
    fn polygon(self, frame: GeographicFrame, above: SurfaceSide) -> Result<Polygon> {
        Ok(match self {
            Self::Full => Polygon::full(),
            Self::SouthCap { upper } => {
                Polygon::surface(parallel(upper, frame, above.reversed())?, Vec::new())
            },
            Self::NorthCap { lower } => {
                Polygon::surface(parallel(lower, frame, above)?, Vec::new())
            },
            Self::Band { lower, upper } => {
                Polygon::surface(parallel(lower, frame, above)?, vec![parallel(
                    upper,
                    frame,
                    above.reversed(),
                )?])
            },
        })
    }
}

/// Admit the complete XY publication before constructing its selected rings.
fn publish(
    intervals: &[[f64; 2]],
    frame: GeographicFrame,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let pole = frame.pole();
    if let [bounds] = intervals
        && matches!(Perimeter::at(*bounds, pole), Perimeter::Full)
    {
        return Ok(Shape::Polygon(Polygon::full()));
    }
    let perimeters = intervals
        .iter()
        .map(|&interval| Perimeter::at(interval, pole));
    let count = perimeters.clone().fold(0_usize, |count, perimeter| {
        count.saturating_add(
            perimeter
                .ring_count()
                .saturating_mul(Ring::MIN_VERTICES_CLOSED),
        )
    });
    budget.add(count)?;
    let orientation = frame.orientation();
    let above = if orientation.longitude_east() == orientation.latitude_north() {
        SurfaceSide::Left
    } else {
        SurfaceSide::Right
    };
    let mut polygons = Vec::with_capacity(intervals.len());
    for perimeter in perimeters {
        polygons.push(perimeter.polygon(frame, above)?);
    }
    Ok(polygon_parts_to_shape(polygons))
}

/// Three strict-minor Chart legs make one exact closed parallel.
fn parallel(latitude: f64, frame: GeographicFrame, interior: SurfaceSide) -> Result<SurfaceRing> {
    let third = frame.longitude().period() / 3.0;
    let points = [0.0, third, -third, 0.0].map(|longitude| Point::new_raw_xy(longitude, latitude));
    Ok(SurfaceRing::new(Ring::closed(Vec::from(points))?, interior))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::NativeChartSource;

    #[rstest::rstest]
    #[case::north_wgs84(1.0, 1.0 / 298.257_223_563)]
    #[case::south_wgs84(-1.0, 1.0 / 298.257_223_563)]
    #[case::north_oblate(1.0, 0.3)]
    #[case::south_oblate(-1.0, 0.3)]
    #[case::north_strong_oblate(1.0, 0.75)]
    #[case::south_strong_oblate(-1.0, 0.75)]
    fn oblate_band_retains_a_native_pole_neighbor(#[case] sign: f64, #[case] flattening: f64) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric =
            GeodesicMetric::from_retained("native angle", frame, 1.0, flattening, None).unwrap();
        let latitude = sign * frame.pole().next_down();
        let pole = sign * frame.pole();
        let center = Point::new_raw_xy(0.0, latitude);
        assert_eq!(
            frame.to_geodesic_point(center).unwrap().y,
            frame
                .to_geodesic_point(Point::new_raw_xy(0.0, pole))
                .unwrap()
                .y
        );
        let gap = (frame.pole() - latitude.abs()) * frame.latitude_radians_per_unit();
        let pole_distance = gap / (1.0 - flattening);
        let travel = GeographicTravel::new(&metric, GeometryModel::Chart, "buffer");
        for (fraction, expected) in [
            (0.25, latitude),
            (0.4, latitude),
            (0.75, pole),
            (1.75, pole),
        ] {
            let distance = pole_distance * fraction;
            let shifted = oblate_shift_latitude(
                latitude,
                sign > 0.0,
                distance,
                &metric,
                DiskRadius::from_parts(distance, 0).unwrap(),
                &travel,
            )
            .unwrap();
            assert_eq!(shifted, expected, "fraction={fraction}");
        }
    }

    fn shift_native(
        intervals: &[[f64; 2]],
        pole: f64,
        distance: f64,
        erosion: bool,
    ) -> Vec<[f64; 2]> {
        morph_intervals(intervals, pole, erosion, |latitude, increasing| {
            Ok(if increasing {
                latitude + distance
            } else {
                latitude - distance
            })
        })
        .unwrap()
    }

    fn band(lower: f64, upper: f64) -> Polygon {
        let frame = GeographicFrame::crs84();
        if same_topological_coordinate(lower, -90.0) {
            Polygon::surface(
                parallel(upper, frame, SurfaceSide::Right).unwrap(),
                Vec::new(),
            )
        } else {
            Polygon::surface(
                parallel(lower, frame, SurfaceSide::Left).unwrap(),
                if same_topological_coordinate(upper, 90.0) {
                    Vec::new()
                } else {
                    vec![parallel(upper, frame, SurfaceSide::Right).unwrap()]
                },
            )
        }
    }

    #[test]
    fn publication_charges_only_actual_parallel_boundaries() {
        let frame = GeographicFrame::crs84();
        for (bounds, rings) in [
            ([-90.0, 90.0], 0),
            ([-90.0, 30.0], 1),
            ([30.0, 90.0], 1),
            ([-30.0, 40.0], 2),
            ([(-90.0_f64).next_up(), 30.0], 2),
        ] {
            let mut budget = ExpansionBudget::new("buffer", "generated records");
            let shape = publish(&[bounds], frame, &mut budget).unwrap();
            assert_eq!(budget.used(), rings * Ring::MIN_VERTICES_CLOSED);
            let source = NativeChartSource::build(&shape, frame).unwrap();
            let query = source.query().unwrap();
            if rings == 0 {
                assert!(query.is_full());
            } else {
                assert_eq!(latitude_intervals(&query, false).unwrap().unwrap(), [
                    bounds
                ]);
            }
        }
    }

    #[test]
    fn native_selected_cap_and_band_keep_their_polar_backgrounds() {
        for bounds in [[30.0, 90.0], [-90.0, 30.0], [-40.0, 70.0]] {
            let source = NativeChartSource::build(
                &Shape::Polygon(band(bounds[0], bounds[1])),
                GeographicFrame::crs84(),
            )
            .unwrap();
            let query = source.query().unwrap();
            assert_eq!(latitude_intervals(&query, false).unwrap().unwrap(), [
                bounds
            ]);
        }
    }

    #[test]
    fn erosion_uses_selected_union_not_independent_original_members() {
        let original = polygon_parts_to_shape(vec![band(-40.0, 20.0), band(0.0, 70.0)]);
        let source = NativeChartSource::build(&original, GeographicFrame::crs84()).unwrap();
        let intervals = latitude_intervals(&source.query().unwrap(), true)
            .unwrap()
            .unwrap();
        assert_eq!(intervals, [[-40.0, 70.0]]);
        assert_eq!(shift_native(&intervals, 90.0, 40.0, true), [[0.0, 30.0]]);
    }

    #[test]
    fn residual_parallel_union_and_isolated_pole_keep_complete_selected_support() {
        let original = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(MULTILINESTRING((0 30,120 30),\
             (-120 30,120 30),(-120 30,0 30)),POINT(37 90))",
        )
        .unwrap();
        let source = NativeChartSource::build(&original, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        let intervals = latitude_intervals(&query, false).unwrap().unwrap();
        assert_eq!(intervals, [[30.0, 30.0], [90.0, 90.0]]);
        assert_eq!(shift_native(&intervals, 90.0, 20.0, false), [
            [10.0, 50.0],
            [70.0, 90.0],
        ]);
        assert!(
            latitude_intervals(&query, true)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn full_parallel_admission_keeps_a_gap_smaller_than_shifted_bank_spacing() {
        for end in [1.0_f64, 1.0_f64.next_down()] {
            let original =
                crate::io::parse_wkt(&format!("LINESTRING(1 30,121 30,-119 30,{end:.17} 30)"))
                    .unwrap();
            let source = NativeChartSource::build(&original, GeographicFrame::crs84()).unwrap();
            let intervals = latitude_intervals(&source.query().unwrap(), false).unwrap();
            assert_eq!(intervals.is_some(), same_topological_coordinate(end, 1.0));
            if same_topological_coordinate(end, 1.0) {
                assert_eq!(intervals.unwrap(), [[30.0, 30.0]]);
            }
        }
    }

    #[test]
    fn partial_parallel_or_nonpolar_point_cannot_disappear_from_positive_support() {
        for input in [
            "LINESTRING(0 30,20 30,0 30)",
            "GEOMETRYCOLLECTION(LINESTRING(0 30,120 30,-120 30,0 30),LINESTRING(0 -30,20 -30))",
            "GEOMETRYCOLLECTION(LINESTRING(0 30,120 30,-120 30,0 30),POINT(0 -40))",
        ] {
            let original = crate::io::parse_wkt(input).unwrap();
            let source = NativeChartSource::build(&original, GeographicFrame::crs84()).unwrap();
            assert!(
                latitude_intervals(&source.query().unwrap(), false)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn adjacent_native_latitudes_need_no_representable_interior_probe() {
        let lower = 1.0_f64;
        let upper = lower.next_up();
        assert!(
            [lower, upper]
                .into_iter()
                .any(|end| same_topological_coordinate(lower.midpoint(upper), end))
        );
        let original = Shape::Polygon(band(lower, upper));
        let source = NativeChartSource::build(&original, GeographicFrame::crs84()).unwrap();
        assert_eq!(
            latitude_intervals(&source.query().unwrap(), true)
                .unwrap()
                .unwrap(),
            [[lower, upper]],
        );
    }

    #[test]
    fn radius_ratio_cancels_only_at_final_native_boundary_coordinates() {
        let distance = 10.0_f64.to_radians();
        let displacement = ExactRational::new(
            ExactDyadic::from_f64(distance),
            ExactDyadic::from_f64(std::f64::consts::PI / 180.0),
        )
        .unwrap();
        assert_eq!(displacement.round().unwrap(), 10.0);
        let low = shifted_latitude(-10.0, true, &displacement, 90.0).unwrap();
        let high = shifted_latitude(10.0, false, &displacement, 90.0).unwrap();
        assert!(low < 0.0);
        assert!(high > 0.0);
        assert_eq!(low, -high);
        // Rounded finite input ratio is below ten by about 3.98e-16;
        // final coordinates near zero have vastly finer spacing.
        assert!(high > 3e-16 && high < 5e-16);
        let intervals = morph_intervals(&[[-10.0, 10.0]], 90.0, true, |latitude, increasing| {
            shifted_latitude(latitude, increasing, &displacement, 90.0)
        })
        .unwrap();
        assert_eq!(intervals, [[low, high]]);
        let exact_ten = ExactRational::from_f64(10.0);
        assert!(
            morph_intervals(&[[-10.0, 10.0]], 90.0, true, |latitude, increasing| {
                shifted_latitude(latitude, increasing, &exact_ten, 90.0)
            })
            .unwrap()
            .is_empty()
        );
    }

    #[test]
    fn retained_native_shift_saturates_before_a_display_overflow() {
        let displacement = ExactRational::new(
            ExactDyadic::from_f64(f64::MAX),
            ExactDyadic::from_f64(f64::from_bits(1)),
        )
        .unwrap();
        assert_eq!(
            shifted_latitude(30.0, true, &displacement, 90.0).unwrap(),
            90.0
        );
        assert_eq!(
            shifted_latitude(30.0, false, &displacement, 90.0).unwrap(),
            -90.0
        );
    }

    #[test]
    fn regularized_cap_and_band_erosion_preserve_thin_survivors_and_drop_collapse() {
        for (source, critical) in [([30.0, 90.0], 60.0), ([-40.0, 70.0], 55.0)] {
            let before = shift_native(&[source], 90.0, critical - 1e-6, true);
            assert_eq!(before.len(), 1);
            assert!(before[0][0] < before[0][1]);
            assert!(shift_native(&[source], 90.0, critical, true).is_empty());
            assert!(shift_native(&[source], 90.0, critical + 1e-6, true).is_empty());
        }
        assert_eq!(shift_native(&[[-90.0, 90.0]], 90.0, 400.0, true), [[
            -90.0, 90.0
        ]]);
    }

    #[test]
    fn dilation_unions_bands_and_saturates_at_poles_without_wrapping() {
        assert_eq!(
            shift_native(&[[-80.0, -30.0], [10.0, 40.0]], 90.0, 25.0, false),
            [[-90.0, 65.0]],
        );
        assert_eq!(shift_native(&[[30.0, 90.0]], 90.0, 400.0, false), [[
            -90.0, 90.0
        ]]);
        let lower = 1.0_f64;
        let upper = lower.next_up();
        assert_eq!(shift_native(&[[lower, upper]], 90.0, 0.0, true), [[
            lower, upper
        ]]);
    }
}
