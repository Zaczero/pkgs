//! Exact original pair admission for complete latitude bands on one Chart.
//!
//! A cut endpoint has two longitude spellings, but one original node and fan.
//! Open arc intervals retain their directed bank until the axis assembler has
//! resolved all hosts; only node matching identifies the two seam spellings.

use super::*;
use crate::crs::GeodesicMetric;
use crate::geographic::retained_exact::edges::{
    retained_edge_displacement, retained_source_parameter_exact,
};
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::SourceCurve;
use crate::work::Unmetered;

/// A single selected slab, bounded by complete parallel circles.
struct Band {
    boundary: Boundary,
    latitudes: [f64; 2],
    /// Original connected exterior faces, in increasing native latitude order.
    outside: [super::super::interfaces::OriginalCoverageFace; 2],
}

/// Borrow both held unchanged lifts, then retain the original contact once per
/// directed comparison. No nominal epoch equality, chord or render bank is used.
#[expect(
    clippy::float_cmp,
    reason = "the original exact latitude levels are representable"
)]
pub(in crate::geometry::space_conversion::regions::coverage) fn retain(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    direct: &SpaceCoordinateRequest<'_>,
    reverse: &SpaceCoordinateRequest<'_>,
) -> Result<Option<OriginalPairRelations>> {
    let TopologyDomain::Chart(frame) = direct.source_domain() else {
        return Ok(None);
    };
    if !direct.unchanged_chart_lift()? || !reverse.unchanged_chart_lift()? {
        return Ok(None);
    }
    let (Some(mut a), Some(mut b)) = (
        band(carrier, frame, reverse)?,
        band(foreign, frame, direct)?,
    ) else {
        return Ok(None);
    };
    if a.latitudes[0].max(b.latitudes[0]) < a.latitudes[1].min(b.latitudes[1]) {
        return Err(GeometryErrorKind::InvalidCoverage {
            operation: "MVTSource",
        }
        .into());
    }
    let (carrier_lower, axis, outside) = if a.latitudes[1] == b.latitudes[0] {
        (true, a.latitudes[1], [a.outside[1], b.outside[0]])
    } else if b.latitudes[1] == a.latitudes[0] {
        (false, a.latitudes[0], [a.outside[0], b.outside[1]])
    } else {
        return Ok(None);
    };
    // Only the physical equator has the existing periodic angular interval
    // evaluator. Other complete parallel hosts need their own clock owner.
    if axis != 0.0 {
        return Ok(None);
    }
    rotate_axis_frame(&mut a.boundary);
    rotate_axis_frame(&mut b.boundary);
    let half = frame.longitude().half_period();
    retain_axis(
        [carrier, foreign],
        [a.boundary, b.boundary],
        -axis,
        !carrier_lower,
        outside,
        Some([-half, half]),
        |_, span, station| {
            let [a, b] = span.points.map(|point| ExactRational::from_f64(point.y));
            ExactRational::from_f64(station)
                .try_subtract(&a)?
                .try_quotient(&b.try_subtract(&a)?)
        },
        |observed, native, _| Ok(Some(shared::retain_chart_equator(observed, native))),
    )
}

/// Prove that every original changing span belongs to one of two whole circles
/// and that the selected original is the slab, not its polar complement.
#[expect(
    clippy::float_cmp,
    reason = "each compared binary64 port was checked against the exact one"
)]
fn band(
    group: &CoverageGroup,
    frame: GeographicFrame,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Option<Band>> {
    let OriginalSource::Chart(source) = &group.source else {
        return Ok(None);
    };
    if source.frame() != frame
        || group.geometry.rows.len() != 1
        || group
            .geometry
            .rows
            .iter()
            .any(|row| !row.lines.is_empty() || !row.points.is_empty())
        || group.geometry.has_full_row()
    {
        return Ok(None);
    }
    let half = frame.longitude().half_period();
    let mut levels = Vec::new();
    let mut spans = Vec::new();
    let mut records = std::collections::BTreeSet::new();
    for interface in &group.geometry.interfaces {
        let dart = dart(interface.span, 0);
        let [a, b] = source.conversion_exact_span_ports(dart);
        let bank_x = |x| -> Result<_> {
            let (canonical, _) = split_rational_native_site_with_work(
                x,
                frame.longitude().period(),
                half,
                &mut Unmetered,
            )?;
            Ok(canonical.into_owned())
        };
        let [left, right] = [bank_x(&a.x)?, bank_x(&b.x)?];
        let (x, y, z) = (left.round()?, a.y.round()?, right.round()?);
        if a.y != b.y
            || [x, y, z].map(ExactRational::from_f64) != [left, a.y, right]
            || y.abs() >= frame.pole()
            || x == z
        {
            return Ok(None);
        }
        let mut longitudes = [x, z];
        if x == -half && z > 0.0 {
            longitudes[0] = half;
        } else if z == -half && x > 0.0 {
            longitudes[1] = half;
        }
        let points = longitudes.map(|x| Point::new_raw_xy(x, y));
        let bank = points.map(|point| [point.x, point.y].map(ExactRational::from_f64));
        let native = SourceCurve::<GeodesicMetric>::new(
            source.conversion_span_points(dart)?,
            crate::geometry::SourceArcContext::new(TopologyDomain::Chart(frame), None),
        )?;
        let edge = native
            .chart_edge()
            .expect("Chart span lends its native evaluator");
        let delta = |edge| -> Result<_> {
            Ok(ExactRational::from_dyadic(retained_edge_displacement(
                edge,
                frame.longitude(),
            )?))
        };
        let width = bank[1][0].try_subtract(&bank[0][0])?;
        if width == ExactRational::from_f64(half)
            || width == ExactRational::from_f64(-half)
            || b.x.try_subtract(&a.x)? != width
            || delta(edge.retained_displacement())? != width
        {
            return Ok(None);
        }
        let nodes = source.span_nodes(interface.span);
        let mut roots = Vec::new();
        for (root, _) in source.source_ranges(dart)? {
            let Some(
                data @ RootSourceData::ChartEdge {
                    frame: root_frame,
                    points,
                    ..
                },
            ) = group.source.catalog().source_root(root)
            else {
                return Ok(None);
            };
            if *root_frame != frame || points.iter().any(|p| p.y != y) {
                return Ok(None);
            }
            let curve = SourceCurve::<GeodesicMetric>::from_root(data, None)?;
            let branch = curve
                .chart_edge()
                .expect("Chart root lends its branch")
                .retained_displacement();
            let [first, last] = bank
                .each_ref()
                .map(|p| retained_source_parameter_exact(frame, branch, [y; 2], p));
            let (Some(first), Some(last)) = (first?, last?) else {
                return Ok(None);
            };
            let parameters = [first, last];
            if delta(branch)?.try_product(&parameters[1].try_subtract(&parameters[0])?)? != width {
                return Ok(None);
            }
            let Some(original_nodes) = source.conversion_original_images(root) else {
                return Ok(None);
            };
            records.extend(original_nodes);
            roots.push(OriginalRootInterval { root, parameters });
            // Literal stored endpoints are independently executed by the actual held
            // direction, including a source spelling outside the canonical bank.
            for point in points {
                let image = coordinates.map_sample_xy(point)?;
                if (image.x, image.y) != (point.x, point.y) {
                    return Ok(None);
                }
            }
        }
        if roots.is_empty() {
            return Ok(None);
        }
        levels.push(y);
        spans.push(Span {
            native: interface.span,
            nodes,
            records: [false; 2],
            points,
            roots,
            unstationed: None,
        });
    }
    levels.sort_unstable_by(f64::total_cmp);
    levels.dedup();
    let [lower, upper] = levels.as_slice() else {
        return Ok(None);
    };
    for level in [lower, upper] {
        let mut intervals = spans
            .iter()
            .filter(|span| span.points[0].y == *level)
            .map(|span| ordered(span.points[0].x, span.points[1].x))
            .collect::<Vec<_>>();
        intervals.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        let mut end = -half;
        for [begin, next] in intervals {
            if begin != end {
                return Ok(None);
            }
            end = next;
        }
        if end != half {
            return Ok(None);
        }
    }
    let [low, high] =
        [-frame.pole(), frame.pole()].map(|y| outside_face(group, Point::new_raw_xy(0.0, y)));
    let (Some(low), Some(high)) = (low?, high?) else {
        return Ok(None);
    };
    for span in &mut spans {
        span.records = span.nodes.map(|node| records.contains(&node));
    }
    Ok(Some(Band {
        boundary: Boundary {
            spans,
            abscissa: [-half, half],
            native_reversed: false,
        },
        latitudes: [*lower, *upper],
        outside: [low, high],
    }))
}
