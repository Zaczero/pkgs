//! Exact original-site minima using the selected-span nearest-support index.
//!
//! One exact partition owns closed selection and original endpoint incidence.
//! Its selected parameter windows feed the existing point/span evaluator.

use super::support::{span_point, span_projection_parameter, support_span_with_endpoints};
use super::{ExactPoint, ExactSourceInventory, PreparedSupport, PrimitiveId, Rational, Result};
use crate::geometry::distance::feature_clearance::FeatureClearance;
use crate::geometry::{CoordinateAxes, Point, Shape};

/// Best measured source site and its independently selected target primitive.
struct FeatureMinimum<'a> {
    squared: Rational,
    source: &'a ExactPoint,
    original: Point,
    target: PrimitiveId,
}

/// Minimize over selected original Cartesian features using one exact partition
/// and the existing selected-span nearest index. Field publication is optional.
pub(crate) fn cartesian_feature_clearance<const WITNESS: bool>(
    shape: &Shape,
    scale: f64,
) -> Result<FeatureClearance> {
    let axes = if WITNESS {
        shape.axes()
    } else {
        CoordinateAxes::XY
    };
    let inventory = if WITNESS {
        ExactSourceInventory::from_rows([shape.into()].into_iter())?
    } else {
        ExactSourceInventory::from_rows_xy([shape.into()].into_iter())?
    };
    let partition = inventory.partition_without_budget()?;
    let sites = inventory.original_feature_sites(&partition, axes)?;
    if sites.is_empty() {
        return Ok(FeatureClearance::EMPTY);
    }
    let selected = inventory.metric_feature_support(&partition)?;
    let mut native_spans = Vec::with_capacity(selected.spans.len());
    let mut spans = Vec::with_capacity(selected.spans.len());
    let mut endpoints = Vec::with_capacity(selected.spans.len());
    for span in &selected.spans {
        native_spans.push(span.native_span as usize);
        let (span, enclosures) = support_span_with_endpoints(span)?;
        spans.push(span);
        endpoints.push(enclosures);
    }
    drop(selected);
    let points = sites
        .iter()
        .map(|point| ExactPoint::from_xy(point.xy()))
        .collect();
    let support = PreparedSupport::from_clearance_parts(spans, points, &endpoints);
    drop(endpoints);
    let support = support?;
    let mut best: Option<FeatureMinimum<'_>> = None;
    for (index, (point, &site)) in support.points.iter().zip(&sites).enumerate() {
        let nearest = support.index.nearest_eligible(
            &support,
            point,
            best.as_ref().map(|minimum| &minimum.squared),
            |primitive| match primitive {
                PrimitiveId::Point(other) => other != index,
                PrimitiveId::Span(span) => {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the selected index and original span IDs were built in one native span order"
                    )]
                    let native = native_spans[span];
                    inventory.feature_edge_eligible(&partition, native, site)
                },
            },
        )?;
        if let Some(nearest) = nearest {
            let squared = nearest.bounds.lower;
            let improves = best.as_ref().map_or(Ok(true), |current| {
                squared
                    .try_cmp(&current.squared)
                    .map(std::cmp::Ordering::is_lt)
            })?;
            if improves {
                let zero = squared.is_zero();
                best = Some(FeatureMinimum {
                    squared,
                    source: point,
                    original: site,
                    target: nearest.primitive,
                });
                if zero {
                    break;
                }
            }
        }
    }
    let Some(FeatureMinimum {
        squared,
        source,
        original,
        target,
    }) = best
    else {
        return Ok(FeatureClearance::EMPTY);
    };
    let distance = squared
        .try_product(&Rational::from_f64(scale).try_product(&Rational::from_f64(scale))?)?
        .round_sqrt()?;
    let pair = if WITNESS {
        let second = match target {
            PrimitiveId::Point(index) => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "point targets retain the original eligible site order"
                )]
                let site = sites[index];
                site
            },
            PrimitiveId::Span(index) => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the winning span is issued by this support's own index"
                )]
                let span = &support.spans[index];
                let parameter = span_projection_parameter(source, span)?;
                let parameter = if parameter.try_cmp(span.lo())?.is_lt() {
                    span.lo().clone()
                } else if parameter.try_cmp(span.hi())?.is_gt() {
                    span.hi().clone()
                } else {
                    parameter
                };
                let point = span_point(span, &parameter)?;
                let coordinates = [point.x().clone(), point.y().clone()];
                let point = Point::new_raw_xy(coordinates[0].round()?, coordinates[1].round()?);
                inventory.resolve_feature_position(coordinates, point, axes)?
            },
        };
        Some((original, second))
    } else {
        None
    };
    Ok(FeatureClearance { distance, pair })
}
