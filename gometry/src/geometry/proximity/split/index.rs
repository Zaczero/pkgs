//! Candidate nomination over immutable original route occurrences.
//!
//! Cartesian facets and periodic affine boxes retain
//! their existing bound owners. Refinement and cut identity stay on OriginalEdge.

use std::ops::ControlFlow;

use super::{
    Curve, ExactRational, OriginalEdge, Point, PointEdgeScratch, ResolvedMetric, Result, Segment,
    Shape, SourcePosition, TopologyDomain, segment_projection,
};
use crate::geographic::GeographicFrame;
use crate::geometry::distance::{
    original_exact_point_envelope, original_literal_envelope, original_point_envelope,
};
use crate::geometry::{ChartBox, ChartEdgeBvh, FacetBvh, PreparedLinework};

/// One index per route, chosen by the bounds valid for its model and metric.
pub(super) enum RouteSearch {
    Coordinate {
        linework: PreparedLinework,
        tree: Option<FacetBvh>,
    },
    Affine {
        frame: GeographicFrame,
        envelopes: Vec<ChartBox>,
        tree: Option<ChartEdgeBvh>,
    },
}

/// Reused traversal storage; no source identities survive a query here.
#[derive(Default)]
pub(super) struct SearchScratch {
    nodes: Vec<u32>,
    metric_nodes: Vec<(u32, f64)>,
}

/// Address the original occurrence named by an index result.
#[expect(
    clippy::indexing_slicing,
    reason = "route search facets and affine envelopes retain the original segment ordinals"
)]
const fn route_edge(edges: &[OriginalEdge], index: usize) -> &OriginalEdge {
    &edges[index]
}

/// Read one bound from the column that built this affine route index.
#[expect(
    clippy::indexing_slicing,
    reason = "index candidates come from this exact envelope census"
)]
const fn envelope_at(envelopes: &[ChartBox], index: usize) -> ChartBox {
    envelopes[index]
}

impl RouteSearch {
    pub(super) fn new(
        shape: &Shape,
        edges: &[OriginalEdge],
        domain: TopologyDomain,
        metric: &ResolvedMetric,
    ) -> Result<Self> {
        if matches!(metric, ResolvedMetric::Planar { .. }) {
            let linework = PreparedLinework::build(shape)?;
            let tree = FacetBvh::build(&linework);
            return Ok(Self::Coordinate { linework, tree });
        }
        let ResolvedMetric::Geodesic(metric) = metric else {
            unreachable!()
        };
        debug_assert!(!matches!(domain, TopologyDomain::Spherical(_)));
        let frame = metric.frame;
        let envelopes = edges
            .iter()
            .map(|edge| match &edge.curve {
                Curve::Chart(edge) => Ok(edge.geodesic_bounds()),
                Curve::Planar => original_literal_envelope(edge.source, frame),
                Curve::Spherical(_) => unreachable!(),
            })
            .collect::<Result<Vec<_>>>()?;
        let tree = ChartEdgeBvh::from_boxes(&envelopes);
        Ok(Self::Affine {
            frame,
            envelopes,
            tree,
        })
    }

    /// Visit every candidate for an input's exact model incidence.
    pub(super) fn input_candidates(
        &self,
        point: Point,
        count: usize,
        scratch: &mut SearchScratch,
        output: &mut Vec<usize>,
    ) -> Result<()> {
        match self {
            Self::Coordinate { .. } => self.exact_candidates(
                &[
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ],
                count,
                scratch,
                output,
            ),
            Self::Affine { frame, .. } => {
                self.affine_candidates(original_point_envelope(point, *frame)?, scratch, output)
            },
        }
    }

    fn affine_candidates(
        &self,
        query: ChartBox,
        scratch: &mut SearchScratch,
        output: &mut Vec<usize>,
    ) -> Result<()> {
        let Self::Affine {
            envelopes, tree, ..
        } = self
        else {
            unreachable!()
        };
        output.clear();
        if let Some(tree) = tree {
            tree.visit_box_candidates(
                |index| envelope_at(envelopes, index),
                query,
                &mut scratch.nodes,
                |index| {
                    output.push(index);
                    Ok(None::<()>)
                },
            )?;
        } else {
            output.extend(0..envelopes.len());
        }
        Ok(())
    }

    fn exact_candidates(
        &self,
        point: &[ExactRational; 2],
        count: usize,
        scratch: &mut SearchScratch,
        output: &mut Vec<usize>,
    ) -> Result<()> {
        match self {
            Self::Coordinate { linework, tree } => {
                output.clear();
                if let Some(tree) = tree {
                    let (west, east) = point[0].outward_bounds()?;
                    let (south, north) = point[1].outward_bounds()?;
                    let probe = Segment {
                        start: crate::geometry::XY::new(west, south),
                        end: crate::geometry::XY::new(east, north),
                    };
                    let _: Option<std::convert::Infallible> = tree
                        .for_each_segment_overlapping_with_ordinal(
                            linework,
                            probe,
                            &mut scratch.nodes,
                            |index, _| {
                                output.push(index);
                                ControlFlow::Continue(())
                            },
                        );
                } else {
                    output.extend(0..count);
                }
                Ok(())
            },
            Self::Affine { frame, .. } => self.affine_candidates(
                original_exact_point_envelope(point, *frame)?,
                scratch,
                output,
            ),
        }
    }

    /// Nominate every occurrence of the exact original affine position.
    pub(super) fn visit_candidates(
        &self,
        chosen: &OriginalEdge,
        position: &SourcePosition,
        count: usize,
        scratch: &mut SearchScratch,
        output: &mut Vec<usize>,
    ) -> Result<()> {
        self.exact_candidates(
            &chosen.exact_coordinates(&position.parameter)?,
            count,
            scratch,
            output,
        )
    }

    /// Single whole-route minimum with source ordinal tie-breaking. Coordinate
    /// selection and thresholds retain exact squared keys; physical queries
    /// refine original curves behind their shared conservative metric bounds.
    pub(super) fn nearest(
        &self,
        edges: &[OriginalEdge],
        point: Point,
        tolerance: f64,
        metric: &ResolvedMetric,
        scratch: &mut SearchScratch,
        point_scratch: &mut PointEdgeScratch,
    ) -> Result<Option<(usize, SourcePosition)>> {
        if let Self::Coordinate {
            linework,
            tree: Some(tree),
        } = self
        {
            let ResolvedMetric::Planar { to_metre } = metric else {
                unreachable!()
            };
            let mut best = None;
            tree.nearest_point_with_stack::<false, true>(
                linework,
                point,
                (tolerance / to_metre.get()).next_up(),
                &|_, _| true,
                &mut scratch.nodes,
                &mut best,
            )?;
            let Some(best) = best else { return Ok(None) };
            if !best
                .distance_key
                .within_scaled_distance(tolerance, to_metre.get())?
            {
                return Ok(None);
            }
            let index = best
                .segment_ordinal()
                .expect("route facets contain only original segments");
            let edge = route_edge(edges, index);
            let projection = segment_projection(point.xy(), Segment {
                start: edge.source[0].xy(),
                end: edge.source[1].xy(),
            })?;
            return Ok(Some((index, SourcePosition {
                parameter: projection.exact_fraction()?,
                exact: true,
                incidence: None,
            })));
        }
        let mut best: Option<(f64, usize, SourcePosition)> = None;
        let mut best_key: Option<crate::geometry::SquaredDistanceKey> = None;
        let mut refine = |index: usize, limit: &mut f64| -> Result<()> {
            let edge = route_edge(edges, index);
            let key = if let ResolvedMetric::Planar { to_metre } = metric {
                let key = crate::geometry::point_segment_exact_distance_key(point.xy(), Segment {
                    start: edge.source[0].xy(),
                    end: edge.source[1].xy(),
                });
                if !key.within_scaled_distance(tolerance, to_metre.get())? {
                    return Ok(());
                }
                // The flat, index-width-declined route visits ordinals in order.
                if let Some(previous) = &best_key
                    && !key.cmp(previous)?.is_lt()
                {
                    return Ok(());
                }
                Some(key)
            } else {
                None
            };
            let (bounds, position) = edge.nearest(point, metric, point_scratch)?;
            if key.is_some()
                || bounds.estimate <= tolerance
                    && best.as_ref().is_none_or(|(distance, ordinal, _)| {
                        bounds.estimate < *distance
                            || bounds.estimate.total_cmp(distance).is_eq() && index < *ordinal
                    })
            {
                *limit = bounds.estimate;
                best_key = key;
                best = Some((bounds.estimate, index, position));
            }
            Ok(())
        };
        let mut limit = tolerance;
        match self {
            Self::Coordinate { .. } => {
                for index in 0..edges.len() {
                    refine(index, &mut limit)?;
                }
            },
            Self::Affine {
                envelopes, tree, ..
            } => {
                let ResolvedMetric::Geodesic(metric) = metric else {
                    unreachable!()
                };
                if let Some(tree) = tree {
                    tree.visit_point_candidates(
                        |index| envelope_at(envelopes, index),
                        point,
                        metric,
                        &mut limit,
                        Some(tolerance),
                        &mut scratch.metric_nodes,
                        |index, _, limit| {
                            refine(index, limit)?;
                            Ok(None::<()>)
                        },
                    )?;
                } else {
                    for index in 0..edges.len() {
                        refine(index, &mut limit)?;
                    }
                }
            },
        }
        Ok(best.map(|(_, index, position)| (index, position)))
    }
}
