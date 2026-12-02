//! Prepared nearest-target evaluation and optional original-curve bounds.
//!
//! One envelope index nominates both curves and isolated sites. Mandatory
//! nearest intervals retain every candidate's lower bound; correspondence
//! proposals are upper bounds only and never become distance values.
//! Threshold targets instead retain an attained sample's metric value plus
//! actual source displacement as their positive upper. Backend allowances stay
//! on negative bounds and on the ordinary extremum target.

use super::super::native_area::NativeAreaBounds;
use super::super::point_distance;
use super::support::{LinearAreaOwner, LinearSupport};
use crate::crs::{ChartEdge, GeodesicMetric, PointEdgeScratch};
use crate::error::Result;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::clearance::{ClearanceObjective, ClearanceSample};
#[cfg(test)]
use crate::geometry::distance::chart_parts::counters;
use crate::geometry::{ChartMetric as _, GeodesicMetric as _, NearestDistanceBounds, Point};

pub(super) struct LinearTarget<
    'source,
    Q,
    const WITNESS: bool,
    const EXACT_CONTACT: bool,
    const BOUNDARY: bool = false,
    const THRESHOLD: bool = false,
> {
    pub(super) support: &'source LinearSupport,
    pub(super) metric: &'source GeodesicMetric,
    pub(super) scratch: PointEdgeScratch,
    pub(super) area_query: &'source Q,
    pub(super) stack: Vec<(u32, f64)>,
    /// Physical displacement allowance for rounded source probes.
    pub(super) source_allowance: f64,
    /// Fixed section eligibility for one clearance operation. Areas and isolated
    /// sites remain unchanged; filtered coverage targets contain sections only.
    pub(super) eligible_section: Option<&'source dyn Fn(usize) -> bool>,
}

/// Original literal target position selected by a nearest-point query.
pub(super) enum LinearNearestWitness {
    Area([crate::geometry::ExactRational; 2]),
    Section {
        index: usize,
        parameter: crate::geometry::ExactRational,
        exact: bool,
    },
    Point(usize),
}

/// Optional bound proposal, never a nearest-distance result.
#[derive(Clone, Copy)]
enum Nomination {
    Point(Point, f64),
    Curve(ChartEdge, [f64; 2], f64),
}

impl<
    Q: Fn(Point, bool) -> Result<bool>,
    const WITNESS: bool,
    const EXACT_CONTACT: bool,
    const BOUNDARY: bool,
    const THRESHOLD: bool,
> ClearanceObjective for LinearTarget<'_, Q, WITNESS, EXACT_CONTACT, BOUNDARY, THRESHOLD>
{
    type Witness = Option<LinearNearestWitness>;

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        _work: &mut crate::geometry::ExpansionBudget,
    ) -> Result<ClearanceSample<Self::Witness>> {
        self.sample(point, absolute_error)
    }
}

impl<
    Q: Fn(Point, bool) -> Result<bool>,
    const WITNESS: bool,
    const EXACT_CONTACT: bool,
    const BOUNDARY: bool,
    const THRESHOLD: bool,
> LinearTarget<'_, Q, WITNESS, EXACT_CONTACT, BOUNDARY, THRESHOLD>
{
    /// Evaluate the existing point-query primitive without a nested frontier.
    ///
    /// Its native point/curve numerical ceiling owns query refinement. Direct
    /// point consumers and analytic source bounds need no generated-work account;
    /// the clearance objective delegates to this same primitive.
    pub(super) fn sample(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
    ) -> Result<ClearanceSample<Option<LinearNearestWitness>>> {
        let literal_preimage = if !BOUNDARY
            && EXACT_CONTACT
            && matches!(&self.support.area_owner, LinearAreaOwner::Literal(_))
        {
            self.support.literal_area_preimage(
                [
                    crate::geometry::ExactRational::from_f64(point.x),
                    crate::geometry::ExactRational::from_f64(point.y),
                ],
                self.metric.frame,
            )?
        } else {
            None
        };
        let covered = if BOUNDARY {
            false
        } else if EXACT_CONTACT && matches!(&self.support.area_owner, LinearAreaOwner::Literal(_)) {
            literal_preimage.is_some()
        } else {
            (self.area_query)(point, true)?
        };
        if covered {
            return Ok(ClearanceSample {
                bounds: self.widen_source(NearestDistanceBounds::ZERO).into(),
                witness: if WITNESS {
                    literal_preimage.map(LinearNearestWitness::Area)
                } else {
                    None
                },
            });
        }
        let mut bounds = NearestDistanceBounds::EMPTY;
        let support = self.support;
        let metric = self.metric;
        let scratch = &mut self.scratch;
        let eligible_section = self.eligible_section;
        let mut best = f64::INFINITY;
        let mut witness = None;
        let mut visit = |index: usize, _lower: f64, best: &mut f64| -> Result<Option<()>> {
            if index < support.sections.len()
                && eligible_section.is_some_and(|eligible| !eligible(index))
            {
                return Ok(None);
            }
            let (candidate, candidate_witness) = if let Some(section) = support.sections.get(index)
            {
                #[cfg(test)]
                counters::target_edge_candidate();
                let (candidate, parameter) = section.nearest::<WITNESS, EXACT_CONTACT, THRESHOLD>(
                    metric,
                    point,
                    absolute_error,
                    scratch,
                )?;
                (
                    candidate,
                    parameter.map(|(parameter, exact)| LinearNearestWitness::Section {
                        index,
                        parameter,
                        exact,
                    }),
                )
            } else {
                let point_index = index.wrapping_sub(support.sections.len());
                let site = support.point_site(point_index);
                let exact_contact = EXACT_CONTACT
                    && matches!(&support.area_owner, LinearAreaOwner::Literal(_))
                    && support.literal_point_matches(
                        point_index,
                        &[
                            crate::geometry::ExactRational::from_f64(point.x),
                            crate::geometry::ExactRational::from_f64(point.y),
                        ],
                        metric.frame,
                    )?;
                if exact_contact {
                    bounds = NearestDistanceBounds {
                        estimate: 0.0,
                        lower: 0.0,
                        upper: 0.0,
                    };
                    if WITNESS {
                        witness = Some(LinearNearestWitness::Point(point_index));
                    }
                    return Ok(Some(()));
                }
                let estimate = point_distance(metric, point, site)?;
                let numerical = metric.point_distance_policy(estimate).backend_floor();
                let position = support.point_position_error(metric, point_index, site)?;
                let allowance = if position == 0.0 {
                    numerical
                } else if numerical == 0.0 {
                    position
                } else {
                    (numerical + position).next_up()
                };
                (
                    NearestDistanceBounds {
                        estimate,
                        lower: (estimate - allowance).max(0.0),
                        upper: if THRESHOLD {
                            metric
                                .point_distance_policy(estimate)
                                .with_source_displacement(position)
                                .attained_upper(estimate)
                        } else {
                            (estimate + allowance).next_up()
                        },
                    },
                    WITNESS.then_some(LinearNearestWitness::Point(point_index)),
                )
            };
            if WITNESS && (candidate.estimate < bounds.estimate || witness.is_none()) {
                witness = candidate_witness;
            }
            if candidate.upper.to_bits() == 0.0_f64.to_bits() {
                bounds = NearestDistanceBounds::ZERO;
                return Ok(Some(()));
            }
            bounds.include(candidate);
            *best = bounds.upper;
            Ok(None)
        };
        if let Some(index) = &support.index {
            index.visit_point_candidates(
                |index| support.envelope(index),
                point,
                metric,
                &mut best,
                None,
                &mut self.stack,
                &mut visit,
            )?;
        } else {
            for index in 0..support.envelopes.len() {
                if visit(index, 0.0, &mut best)?.is_some() {
                    break;
                }
            }
        }
        Ok(ClearanceSample {
            bounds: self.widen_source(bounds).into(),
            witness,
        })
    }
    fn widen_source(&self, mut bounds: NearestDistanceBounds) -> NearestDistanceBounds {
        if self.source_allowance > 0.0 {
            bounds.lower = (bounds.lower - self.source_allowance)
                .max(0.0)
                .next_down()
                .max(0.0);
            bounds.upper = (bounds.upper + self.source_allowance).next_up();
        }
        bounds
    }

    /// Find exact physical contact with this literal support without optimizing.
    pub(super) fn literal_contact(
        &mut self,
        coordinates: &[crate::geometry::ExactRational; 2],
    ) -> Result<Option<LinearNearestWitness>> {
        if let Some(preimage) = self
            .support
            .literal_area_preimage(coordinates.clone(), self.metric.frame)?
        {
            return Ok(Some(LinearNearestWitness::Area(preimage)));
        }
        let support = self.support;
        let frame = self.metric.frame;
        let [longitude, latitude] = coordinates;
        let axis = frame.longitude();
        let (native, _) = split_rational_native_site_with_work(
            longitude,
            axis.period(),
            axis.half_period(),
            &mut crate::work::Unmetered,
        )?;
        let longitude = axis
            .canonicalize(native.round()?)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let point = Point::new_raw_xy(
            longitude.get(),
            crate::geographic::Latitude::from_admitted(frame, latitude.round()?).get(),
        );
        let mut visit = |index: usize, _lower: f64, _best: &mut f64| {
            if let Some(section) = support.sections.get(index) {
                Ok(section
                    .literal_preimage_exact(coordinates, frame)?
                    .map(|parameter| LinearNearestWitness::Section {
                        index,
                        parameter,
                        exact: true,
                    }))
            } else {
                let point_index = index.wrapping_sub(support.sections.len());
                Ok(support
                    .literal_point_matches(point_index, coordinates, frame)?
                    .then_some(LinearNearestWitness::Point(point_index)))
            }
        };
        let mut best = 0.0;
        if let Some(index) = &support.index {
            index.visit_point_candidates(
                |index| support.envelope(index),
                point,
                self.metric,
                &mut best,
                Some(0.0),
                &mut self.stack,
                &mut visit,
            )
        } else {
            for index in 0..support.envelopes.len() {
                if let Some(witness) = visit(index, 0.0, &mut best)? {
                    return Ok(Some(witness));
                }
            }
            Ok(None)
        }
    }

    /// Prove a zero bound from admitted area support without updating the search.
    pub(super) fn native_rectangle_upper(&self, bounds: NativeAreaBounds) -> Result<Option<f64>> {
        if BOUNDARY {
            return Ok(None);
        }
        if !(self.area_query)(bounds.center(), true)? {
            return Ok(None);
        }
        for region in &self.support.areas {
            if region.boundary_may_intersect(bounds, self.metric.frame)? {
                return Ok(None);
            }
        }
        Ok(Some(0.0))
    }

    pub(super) fn chart_curve_upper(
        &mut self,
        source: &ChartEdge,
        [start, end]: [f64; 2],
    ) -> Result<Option<f64>> {
        let (original, split) = self.chart_curve_upper_candidate(source, [start, end])?;
        let Some(split) = split else {
            return Ok(original);
        };
        let (left, _) = self.chart_curve_upper_candidate(source, [start, split])?;
        let (right, _) = self.chart_curve_upper_candidate(source, [split, end])?;
        Ok(match (original, left, right) {
            (original, Some(left), Some(right)) => {
                let partitioned = left.max(right);
                Some(original.map_or(partitioned, |upper| upper.min(partitioned)))
            },
            (original, ..) => original,
        })
    }

    /// Nominate one retained target contributor and bound the entire source
    /// interval against it. A projected target endpoint may also nominate a
    /// source partition, which the caller must bound on both sides.
    fn chart_curve_upper_candidate(
        &mut self,
        source: &ChartEdge,
        interval: [f64; 2],
    ) -> Result<(Option<f64>, Option<f64>)> {
        use super::super::curve_bounds::fixed_site_interval_upper;
        let mut upper = f64::INFINITY;
        let mut split = None;
        let center = source.chart_position(f64::midpoint(interval[0], interval[1]))?;
        let mut nominated = None;
        let mut nearest_proposal = f64::INFINITY;
        let support = self.support;
        let metric = self.metric;
        let eligible_section = self.eligible_section;
        let mut visit = |index: usize, _lower: f64, best: &mut f64| -> Result<Option<()>> {
            if index < support.sections.len()
                && eligible_section.is_some_and(|eligible| !eligible(index))
            {
                return Ok(None);
            }
            let (candidate, point) = if let Some(section) = support.sections.get(index) {
                #[cfg(test)]
                counters::target_edge_candidate();
                let view = section.correspondence_view(metric, center)?;
                let parameter = view
                    .edge
                    .projection_parameter(center)?
                    .clamp(view.parameters[0], view.parameters[1]);
                (
                    Nomination::Curve(view.edge, view.parameters, view.displacement),
                    view.edge.chart_position(parameter)?,
                )
            } else {
                let point_index = index.wrapping_sub(support.sections.len());
                let point = support.point_site(point_index);
                (
                    Nomination::Point(
                        point,
                        support.point_position_error(metric, point_index, point)?,
                    ),
                    point,
                )
            };
            let distance = point_distance(metric, center, point)?;
            if distance < *best {
                *best = distance;
                nominated = Some(candidate);
            }
            Ok(None)
        };
        if let Some(index) = &support.index {
            index.visit_point_candidates(
                |index| support.envelope(index),
                center,
                metric,
                &mut nearest_proposal,
                None,
                &mut self.stack,
                &mut visit,
            )?;
        } else {
            for index in 0..support.envelopes.len() {
                visit(index, 0.0, &mut nearest_proposal)?;
            }
        }
        if let Some(Nomination::Point(point, position_error)) = nominated {
            let site_upper = fixed_site_interval_upper(source, interval, point, metric)?;
            let site_upper = if position_error == 0.0 {
                site_upper
            } else {
                (site_upper + position_error).next_up()
            };
            upper = upper.min(site_upper);
        } else if let Some(Nomination::Curve(edge, parameters, position_allowance)) = nominated {
            let source_points = [
                source.chart_position(interval[0])?,
                source.chart_position(interval[1])?,
            ];
            // Independent endpoint minima can select the same physical visit
            // on a closed target and discard its retained traversal. Both full
            // selected-span maps are genuine correspondences; the variation
            // owner qualifies their entire curves, not just these endpoints.
            for target_parameters in [parameters, [parameters[1], parameters[0]]] {
                if let Some(candidate) = self.correspondence_upper(
                    source,
                    &edge,
                    interval,
                    target_parameters,
                    &source_points,
                    position_allowance,
                )? {
                    upper = upper.min(candidate);
                }
            }
            // This map is only a candidate upper bound. Any two positions on
            // the retained target interval define a valid correspondence, so
            // an expensive physical endpoint minimum is unnecessary here.
            let mut target_parameters = [0.0; 2];
            for (point, target) in source_points.into_iter().zip(&mut target_parameters) {
                *target = edge
                    .projection_parameter(point)?
                    .clamp(parameters[0], parameters[1]);
            }
            // A source endpoint clipped to this target section can be nearer
            // to an adjacent contributor. Project the clipped endpoint onto
            // the source only to nominate a partition; both resulting source
            // intervals still need their own complete correspondence bounds.
            for boundary in parameters {
                let [left, right] = target_parameters;
                if (left.total_cmp(&boundary).is_eq() && right.total_cmp(&boundary).is_ne())
                    || (right.total_cmp(&boundary).is_eq() && left.total_cmp(&boundary).is_ne())
                {
                    let point = edge.chart_position(boundary)?;
                    let parameter = source.projection_parameter(point)?;
                    if parameter > interval[0] && parameter < interval[1] {
                        split = Some(parameter);
                        break;
                    }
                }
            }
            if let Some(candidate) = self.correspondence_upper(
                source,
                &edge,
                interval,
                target_parameters,
                &source_points,
                position_allowance,
            )? {
                upper = upper.min(candidate);
            }
        }
        Ok((upper.is_finite().then_some(upper), split))
    }

    /// Bound one admitted affine parameter map without selecting a nearest site.
    fn correspondence_upper(
        &self,
        source: &ChartEdge,
        target: &ChartEdge,
        source_interval: [f64; 2],
        target_interval: [f64; 2],
        source_points: &[Point; 2],
        position_allowance: f64,
    ) -> Result<Option<f64>> {
        let target_points = [
            target.chart_position(target_interval[0])?,
            target.chart_position(target_interval[1])?,
        ];
        let distances = [
            point_distance(self.metric, source_points[0], target_points[0])?,
            point_distance(self.metric, source_points[1], target_points[1])?,
        ];
        #[cfg(test)]
        super::super::counters::moving_correspondence_evaluation();
        Ok(self
            .metric
            .chart_edge_moving_correspondence_upper(
                source,
                target,
                source_interval,
                target_interval,
                source_points,
                &target_points,
                distances,
            )
            .map(|upper| {
                (upper
                    + position_allowance
                    + self
                        .metric
                        .geodesic_numerical_policy()
                        .evaluation_allowance(8.0))
                .next_up()
            }))
    }
}
