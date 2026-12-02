//! Original-site separation over one prepared literal or Chart source scope.
//!
//! Original endpoint incidence filters the existing nearest-target traversal.
//! The winning source parameter is published by its canonical source owner.

use super::LinearTarget;
use super::support::{LinearAreaOwner, LinearCurve, LinearSupport};
use super::target::LinearNearestWitness;
use crate::crs::{GeodesicMetric, PointEdgeScratch};
use crate::error::Result;
use crate::geometry::distance::feature_clearance::{FeatureClearance, physical_site_pair};
use crate::geometry::{
    ChartEdgeBvh, GeodesicMetric as _, Point, Shape, SourceArcContext, TopologyDomain,
};

/// Compare original sites against this one selected original-curve scope.
/// Source preparation and scratch survive every indexed nearest query.
pub(in crate::geometry::distance) fn linear_feature_clearance<const WITNESS: bool>(
    shape: &Shape,
    domain: TopologyDomain,
    metric: &GeodesicMetric,
    context: &SourceArcContext<'_, '_>,
) -> Result<FeatureClearance> {
    let axes = if WITNESS {
        shape.axes()
    } else {
        crate::geometry::CoordinateAxes::XY
    };
    let mut sites = Vec::new();
    let mut support = match domain {
        TopologyDomain::Cartesian => LinearSupport::literal_with_feature_sites::<true>(
            shape,
            metric.frame,
            WITNESS,
            Some((&mut sites, axes)),
        )?,
        TopologyDomain::Chart(frame) => {
            let support = LinearSupport::chart_features(shape, frame, true)?;
            let LinearAreaOwner::Chart(owner) = &support.area_owner else {
                unreachable!("Chart source");
            };
            if let Some(point) = owner.original_feature_contact(axes, context)? {
                return Ok(FeatureClearance {
                    distance: 0.0,
                    pair: Some((point, point)),
                });
            }
            sites = owner.original_feature_sites(axes, context)?;
            support
        },
        TopologyDomain::Spherical(_) => unreachable!("normal sources retain their spherical owner"),
    };
    if sites.is_empty() {
        return Ok(FeatureClearance::EMPTY);
    }
    // Only original sites participate in site/site minima. The nearest edge
    // target must not reintroduce isolated sites or filled-area membership.
    support.points.clear();
    support.envelopes.truncate(support.sections.len());
    support.index = ChartEdgeBvh::from_boxes(&support.envelopes);
    let mut output = physical_site_pair(&sites, metric)?;
    let query = |_: Point, _: bool| Ok(false);
    let mut scratch = PointEdgeScratch::new();
    let mut stack = Vec::new();
    let mut winning = None;
    for &site in &sites {
        if output.distance == 0.0 {
            break;
        }
        let eligible = |index: usize| match &support.section(index).curve {
            LinearCurve::Literal(_) => support.literal_feature_section_eligible(index, site),
            LinearCurve::Chart(edge) => ![0.0, 1.0].into_iter().any(|parameter| {
                let end = edge
                    .chart_position(parameter)
                    .expect("admitted source endpoint");
                metric.frame.quotient_vertex(site.x, site.y)
                    == metric.frame.quotient_vertex(end.x, end.y)
            }),
        };
        let mut target = LinearTarget::<_, true, false> {
            support: &support,
            metric,
            scratch: std::mem::take(&mut scratch),
            area_query: &query,
            stack: std::mem::take(&mut stack),
            source_allowance: 0.0,
            eligible_section: Some(&eligible),
        };
        let floor = metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0);
        let nearest = target.sample(site, floor.is_finite().then_some(floor))?;
        scratch = target.scratch;
        stack = target.stack;
        if let Some(witness) = nearest.witness
            && nearest.bounds.estimate < output.distance
        {
            output.distance = nearest.bounds.estimate;
            winning = Some((site, witness));
        }
    }
    if let Some((site, witness)) = winning {
        if !WITNESS {
            output.pair = None;
            return Ok(output);
        }
        let LinearNearestWitness::Section {
            index,
            parameter,
            exact,
        } = witness
        else {
            unreachable!("feature target contains edges alone");
        };
        let point = match &support.area_owner {
            LinearAreaOwner::Literal(_) => {
                support.resolve_literal_section(index, &parameter, axes, metric, exact)?
            },
            LinearAreaOwner::Chart(owner) => {
                let section = support.section(index);
                let (span, nodes) = section.chart_identity.expect("feature retains Q identity");
                let node = if exact {
                    if parameter.try_cmp(&section.parameters[0])?.is_eq() {
                        nodes[0]
                    } else if parameter.try_cmp(&section.parameters[1])?.is_eq() {
                        nodes[1]
                    } else {
                        None
                    }
                } else {
                    None
                };
                let LinearCurve::Chart(edge) = &section.curve else {
                    unreachable!("Chart source");
                };
                let point = edge.chart_position(parameter.round()?.clamp(0.0, 1.0))?;
                owner.resolve_feature_witness(span, node, point, axes, context)?
            },
        };
        output.pair = Some((site, point));
    }
    Ok(output)
}
