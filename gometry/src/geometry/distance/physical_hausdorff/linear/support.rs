//! Immutable selected linear support and its original-curve parameter windows.
//!
//! Preparation keeps native topology as the selection authority and derives
//! only metric intervals, conservative envelopes and source-cell covers.

use std::collections::BTreeMap;

use super::super::native_area::{NativeArea, NativeAreaBounds};
use crate::crs::{ChartEdge, GeodesicMetric, PointEdgeScratch};
use crate::error::Result;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geographic::{GeographicFrame, PlanarGeographicPath};
use crate::geometry::interval::PI_UPPER;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::overlay::{
    AreaLocationStrategy, ExactMetricNode, ExactSourceInventory, SourceRecordScratch,
};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::{
    AreaLocationLabels, ChartBox, ChartEdgeBvh, ExactDyadic, ExactLocationIndex, ExactRational,
    GeodesicMetric as _, GeodesicNumericalPolicy, GeometryErrorKind, NearestDistanceBounds, Point,
    PointEdgeQueryResult, PointKey, Shape, TopologyDomain,
};
use crate::work::Unmetered;

#[cfg(test)]
mod tests;

pub(super) enum LinearCurve {
    Literal([Point; 2]),
    Chart(ChartEdge),
}

pub(super) struct LinearSection {
    pub(super) curve: LinearCurve,
    /// Same-owner Q span and qualified original endpoint images. Original
    /// contributors remain available from the span's canonical owner.
    pub(super) chart_identity: Option<(u32, [Option<u32>; 2])>,
    pub(super) parameters: [ExactRational; 2],
    /// Angular construction displacement, scaled by the current measuring surface.
    pub(super) construction_angle: Option<Box<ExactRational>>,
}

/// A bounded affine view of a selected original source interval.
///
/// The physical displacement covers construction and native/parameter rounding
/// uniformly across the view, independently of point-kernel backend allowances.
pub(super) struct LinearChartView {
    pub(super) edge: ChartEdge,
    pub(super) parameters: [f64; 2],
    pub(super) displacement: f64,
}

/// Position on one complete original literal edge, retaining its source parameter.
///
/// Proximity edits use the same periodic nearest-window reduction and physical
/// query as selected literal support. This lends measurement without building a
/// selected graph or replacing the original edge by its local metric chart.
pub(in crate::geometry) fn original_literal_nearest(
    metric: &GeodesicMetric,
    source: [Point; 2],
    point: Point,
    scratch: &mut PointEdgeScratch,
) -> Result<(NearestDistanceBounds, Option<(ExactRational, bool)>)> {
    LinearSection::original(source, false, metric.frame)?
        .nearest::<true, true, false>(metric, point, None, scratch)
}

/// Find a nearest position within an admitted closed original-parameter window.
///
/// Both limits belong to `[0,1]`; either direction and a singleton are accepted.
/// Search and periodic preimage reduction use this window on the immutable
/// original pair, rather than clipping a whole-edge witness afterward. Returned
/// parameters stay in the original namespace. The witness's exact-location flag
/// does not grant original endpoint identity or attribute eligibility.
pub(in crate::geometry) fn original_literal_nearest_between(
    metric: &GeodesicMetric,
    source: [Point; 2],
    parameters: &[ExactRational; 2],
    point: Point,
    scratch: &mut PointEdgeScratch,
) -> Result<(NearestDistanceBounds, Option<(ExactRational, bool)>)> {
    original_nearest_between(
        metric,
        LinearCurve::Literal(source),
        parameters,
        point,
        scratch,
    )
}

/// Find a nearest position within an original retained Chart edge's window.
///
/// The edge uses the metric's native frame and retains its issuing longitude
/// branch, including half-turn direction. Limits are admitted within `[0,1]`;
/// either direction and a singleton are accepted. The same original-curve
/// search restricts the window before choosing a witness. Returned parameters
/// remain in the original namespace and grant no endpoint or attribute credit.
pub(in crate::geometry) fn original_chart_nearest_between(
    metric: &GeodesicMetric,
    source: ChartEdge,
    parameters: &[ExactRational; 2],
    point: Point,
    scratch: &mut PointEdgeScratch,
) -> Result<(NearestDistanceBounds, Option<(ExactRational, bool)>)> {
    original_nearest_between(
        metric,
        LinearCurve::Chart(source),
        parameters,
        point,
        scratch,
    )
}

/// Normalize one admitted original window before its model-owned nearest search.
fn original_nearest_between(
    metric: &GeodesicMetric,
    curve: LinearCurve,
    parameters: &[ExactRational; 2],
    point: Point,
    scratch: &mut PointEdgeScratch,
) -> Result<(NearestDistanceBounds, Option<(ExactRational, bool)>)> {
    let mut section = LinearSection {
        curve,
        chart_identity: None,
        parameters: parameters.clone(),
        construction_angle: None,
    };
    if section.parameters[0]
        .try_cmp(&section.parameters[1])?
        .is_gt()
    {
        section.parameters.swap(0, 1);
    }
    section.nearest::<true, true, false>(metric, point, None, scratch)
}

/// Physical cover of a complete original affine edge, without selected topology.
pub(in crate::geometry) fn original_affine_cover(
    metric: &GeodesicMetric,
    source: [Point; 2],
    chart: bool,
) -> Result<(Point, f64)> {
    LinearSection::original(source, chart, metric.frame)?.physical_cover(metric, [0.0, 1.0])
}

/// Physical chart enclosure of the complete original literal curve.
pub(in crate::geometry) fn original_literal_envelope(
    source: [Point; 2],
    frame: GeographicFrame,
) -> Result<ChartBox> {
    let section = LinearSection::original(source, false, frame)?;
    physical_box(section.native_bounds(frame, [0.0, 1.0])?, frame)
}

/// Enclose an original exact position without first publishing rounded XY.
pub(in crate::geometry) fn original_exact_point_envelope(
    point: &[ExactRational; 2],
    frame: GeographicFrame,
) -> Result<ChartBox> {
    physical_box(
        NativeAreaBounds::from_exact_endpoints([point.clone(), point.clone()])?,
        frame,
    )
}

/// Conservative physical envelope of an admitted point, including aliases and poles.
pub(in crate::geometry) fn original_point_envelope(
    point: Point,
    frame: GeographicFrame,
) -> Result<ChartBox> {
    physical_box(
        NativeAreaBounds {
            x: [point.x; 2],
            y: [point.y; 2],
        },
        frame,
    )
}

impl LinearSection {
    /// Preserve the complete original parameter interval and its curve interpretation.
    fn original(source: [Point; 2], chart: bool, frame: GeographicFrame) -> Result<Self> {
        Ok(Self {
            curve: if chart {
                LinearCurve::Chart(ChartEdge::new(source[0], source[1], frame)?)
            } else {
                LinearCurve::Literal(source)
            },
            chart_identity: None,
            parameters: [ExactRational::zero(), ExactRational::one()],
            construction_angle: None,
        })
    }

    /// Cover one parameter window using the same allowance as clearance probes.
    pub(super) fn physical_cover(
        &self,
        metric: &GeodesicMetric,
        interval: [f64; 2],
    ) -> Result<(Point, f64)> {
        let local = f64::midpoint(interval[0], interval[1]);
        let center = self.point(metric.frame, local)?;
        let extent = self.physical_patch_cover(metric, interval)?;
        let publication = self.probe_position_error(metric, local, center)?;
        let construction = self.construction_allowance(metric)?;
        Ok((center, (extent + publication + construction).next_up()))
    }

    /// Convert the retained angular cover under the current measuring surface.
    pub(super) fn construction_allowance(&self, metric: &GeodesicMetric) -> Result<f64> {
        self.construction_angle.as_ref().map_or(Ok(0.0), |angle| {
            metric.exact_normal_displacement_upper(angle)
        })
    }

    /// Whether the interval is carried by exact literal-source parameters.
    ///
    /// Chart interval parameters are projected native ports; zero measured
    /// construction error does not qualify them as selected source positions.
    pub(super) const fn has_selected_literal_interval(&self) -> bool {
        matches!(self.curve, LinearCurve::Literal(_))
    }

    /// Whether this section retains one selected native Chart span.
    pub(super) const fn has_selected_chart_span(&self) -> bool {
        matches!(self.curve, LinearCurve::Chart(_))
    }

    /// Find an exact physical preimage within this selected literal interval.
    pub(super) fn literal_preimage(
        &self,
        point: Point,
        frame: GeographicFrame,
    ) -> Result<Option<ExactRational>> {
        let LinearCurve::Literal(source) = &self.curve else {
            unreachable!("literal preimages use literal selected sections")
        };
        PlanarGeographicPath::from_admitted(frame, source).physical_preimage_between(
            point,
            &self.parameters,
            &mut Unmetered,
        )
    }

    /// Find an exact physical preimage of an exact native position.
    pub(super) fn literal_preimage_exact(
        &self,
        point: &[ExactRational; 2],
        frame: GeographicFrame,
    ) -> Result<Option<ExactRational>> {
        let LinearCurve::Literal(source) = &self.curve else {
            unreachable!("literal preimages use literal selected sections")
        };
        PlanarGeographicPath::from_admitted(frame, source).physical_preimage_between_exact(
            point,
            &self.parameters,
            &mut Unmetered,
        )
    }

    /// Original parameters bounding this selected section.
    pub(super) const fn original_parameters(&self) -> &[ExactRational; 2] {
        &self.parameters
    }

    /// Exact original coordinates at a retained literal parameter.
    pub(super) fn literal_coordinates(
        &self,
        parameter: &ExactRational,
        frame: GeographicFrame,
    ) -> Result<[ExactRational; 2]> {
        let LinearCurve::Literal(source) = &self.curve else {
            unreachable!("literal coordinates use literal selected sections")
        };
        PlanarGeographicPath::from_admitted(frame, source)
            .source_coordinates_at(parameter, &mut Unmetered)
    }

    /// Exact physical contact between two retained literal sections.
    pub(super) fn literal_contact(
        &self,
        other: &Self,
        frame: GeographicFrame,
    ) -> Result<Option<[ExactRational; 2]>> {
        let (LinearCurve::Literal(first), LinearCurve::Literal(second)) =
            (&self.curve, &other.curve)
        else {
            unreachable!("literal contact uses literal selected sections")
        };
        PlanarGeographicPath::from_admitted(frame, first).physical_section_contact(
            &self.parameters,
            PlanarGeographicPath::from_admitted(frame, second),
            &other.parameters,
            &mut Unmetered,
        )
    }

    pub(super) fn parameter(&self, local: f64) -> Result<ExactRational> {
        self.parameters[0].try_add(
            &self.parameters[1]
                .try_subtract(&self.parameters[0])?
                .try_product(&ExactRational::from_f64(local))?,
        )
    }

    pub(super) fn point(&self, frame: GeographicFrame, local: f64) -> Result<Point> {
        let parameter = self.parameter(local)?;
        match &self.curve {
            LinearCurve::Literal(source) => PlanarGeographicPath::from_admitted(frame, source)
                .position_at(&parameter, &mut Unmetered),
            LinearCurve::Chart(edge) => edge.chart_position(parameter.round()?.clamp(0.0, 1.0)),
        }
    }

    /// Evaluate a source probe; when required, identify its covered parameter.
    pub(super) fn source_probe(
        &self,
        frame: GeographicFrame,
        local: f64,
        require_covered: bool,
    ) -> Result<(Point, Option<ExactRational>)> {
        let LinearCurve::Literal(source) = &self.curve else {
            return Ok((self.point(frame, local)?, None));
        };
        let parameter = self.parameter(local)?;
        let path = PlanarGeographicPath::from_admitted(frame, source);
        let [x, y] = path.source_coordinates_at(&parameter, &mut Unmetered)?;
        let point = if parameter.is_zero() {
            source[0].to_xy()
        } else if parameter.try_cmp(&ExactRational::from_f64(1.0))?.is_eq() {
            source[1].to_xy()
        } else {
            Point::new_raw_xy(x.round()?, y.round()?)
        };
        if !require_covered {
            return Ok((point, None));
        }
        if x.try_cmp(&ExactRational::from_f64(point.x))?.is_eq()
            && y.try_cmp(&ExactRational::from_f64(point.y))?.is_eq()
        {
            return Ok((point, Some(parameter)));
        }
        let start_x = ExactRational::from_f64(source[0].x);
        let start_y = ExactRational::from_f64(source[0].y);
        let dx = ExactRational::from_f64(source[1].x).try_subtract(&start_x)?;
        let dy = ExactRational::from_f64(source[1].y).try_subtract(&start_y)?;
        let point_x = ExactRational::from_f64(point.x);
        let point_y = ExactRational::from_f64(point.y);
        let candidate = if !dx.is_zero() {
            point_x.try_subtract(&start_x)?.try_quotient(&dx)?
        } else if !dy.is_zero() {
            point_y.try_subtract(&start_y)?.try_quotient(&dy)?
        } else {
            return Ok((point, None));
        };
        let covered = !candidate.try_cmp(&self.parameters[0])?.is_lt()
            && !candidate.try_cmp(&self.parameters[1])?.is_gt()
            && start_x
                .try_add(&dx.try_product(&candidate)?)?
                .try_cmp(&point_x)?
                .is_eq()
            && start_y
                .try_add(&dy.try_product(&candidate)?)?
                .try_cmp(&point_y)?
                .is_eq();
        Ok((point, covered.then_some(candidate)))
    }

    /// View this selected patch with its interval-wide positioning cover.
    /// A literal patch wider than one longitude period remains with the source
    /// frontier rather than becoming a shortened metric curve.
    pub(super) fn chart_view(
        &self,
        metric: &GeodesicMetric,
        interval: [f64; 2],
    ) -> Result<Option<LinearChartView>> {
        let frame = metric.frame;
        let parameters = [self.parameter(interval[0])?, self.parameter(interval[1])?];
        let (edge, rounded) = match &self.curve {
            LinearCurve::Chart(edge) => (*edge, [
                parameters[0].round()?.clamp(0.0, 1.0),
                parameters[1].round()?.clamp(0.0, 1.0),
            ]),
            LinearCurve::Literal(source) => {
                let longitude = ExactRational::from_f64(source[1].x)
                    .try_subtract(&ExactRational::from_f64(source[0].x))?
                    .try_product(&parameters[1].try_subtract(&parameters[0])?)?;
                let period = ExactRational::from_f64(frame.longitude().period());
                let negative_period = ExactRational::zero().try_subtract(&period)?;
                if longitude.try_cmp(&period)?.is_gt()
                    || longitude.try_cmp(&negative_period)?.is_lt()
                {
                    return Ok(None);
                }
                let ([start, end], longitude) = PlanarGeographicPath::from_admitted(frame, source)
                    .metric_interval_between(&parameters, &mut Unmetered)?;
                (ChartEdge::from_retained(start, end, frame, longitude)?, [
                    0.0, 1.0,
                ])
            },
        };
        self.metric_view(metric, edge, rounded, &parameters)
            .map(Some)
    }

    /// Nominate an original target interval for a whole-source correspondence.
    ///
    /// Prefer the complete selected interval when it fits one metric chart.
    /// A midpoint's point-nearest window preserves one minimum, but may discard
    /// the moving target positions needed elsewhere on the source patch.
    pub(super) fn correspondence_view(
        &self,
        metric: &GeodesicMetric,
        point: Point,
    ) -> Result<LinearChartView> {
        if let Some(view) = self.chart_view(metric, [0.0, 1.0])? {
            return Ok(view);
        }
        let LinearCurve::Literal(source) = &self.curve else {
            unreachable!("an original Chart edge has a bounded retained branch");
        };
        let frame = metric.frame;
        let window = PlanarGeographicPath::from_admitted(frame, source).nearest_window_between(
            point,
            &self.parameters,
            &mut Unmetered,
        )?;
        let ([start, end], longitude) = window.metric_interval(&mut Unmetered)?;
        self.metric_view(
            metric,
            ChartEdge::from_retained(start, end, frame, longitude)?,
            [0.0, 1.0],
            window.source_parameters(),
        )
    }

    /// Cover the original-to-view affine displacement at both interval ends.
    ///
    /// Both laws retain the same longitude branch and are affine in native
    /// ordinates. The angular coordinate-difference norm is convex, so its
    /// endpoint maximum covers the entire correspondence.
    fn metric_view(
        &self,
        metric: &GeodesicMetric,
        edge: ChartEdge,
        parameters: [f64; 2],
        original: &[ExactRational; 2],
    ) -> Result<LinearChartView> {
        let endpoints = self.native_curve_endpoints(metric.frame)?;
        let mut displacement = 0.0_f64;
        for (original, rounded) in original.iter().zip(parameters) {
            let intended = Self::native_position_at_parameter(&endpoints, original)?;
            let represented = edge
                .exact_chart_position(&ExactDyadic::from_f64(rounded))?
                .map(ExactRational::from_dyadic);
            let angle = native_positions_angular_error(metric.frame, intended, represented)?;
            displacement = displacement.max(metric.exact_normal_displacement_upper(&angle)?);
        }
        let construction = self.construction_allowance(metric)?;
        let displacement = if construction == 0.0 {
            displacement
        } else if displacement == 0.0 {
            construction
        } else {
            (construction + displacement).next_up()
        };
        Ok(LinearChartView {
            edge,
            parameters,
            displacement,
        })
    }

    fn native_curve_endpoints(&self, frame: GeographicFrame) -> Result<[[ExactRational; 2]; 2]> {
        let endpoints = match &self.curve {
            LinearCurve::Literal([start, end]) => [
                [
                    ExactRational::from_f64(start.x),
                    ExactRational::from_f64(start.y),
                ],
                [
                    ExactRational::from_f64(end.x),
                    ExactRational::from_f64(end.y),
                ],
            ],
            LinearCurve::Chart(edge) => {
                let retained = edge.retained_displacement();
                let start = [
                    ExactRational::from_f64(retained.endpoints()[0].get()),
                    ExactRational::from_f64(edge.chart_position(0.0)?.y),
                ];
                let end = [
                    ExactRational::from_f64(retained.endpoints()[1].get()).try_add(
                        &ExactRational::from_f64(frame.longitude().period()).try_product(
                            &ExactRational::from_dyadic(crate::geometry::ExactDyadic::from_i64(
                                retained.periods(),
                            )),
                        )?,
                    )?,
                    ExactRational::from_f64(edge.chart_position(1.0)?.y),
                ];
                [start, end]
            },
        };
        Ok(endpoints)
    }

    fn exact_native_position(
        &self,
        endpoints: &[[ExactRational; 2]; 2],
        local: f64,
    ) -> Result<[ExactRational; 2]> {
        Self::native_position_at_parameter(endpoints, &self.parameter(local)?)
    }

    /// Evaluate an original affine source parameter without coordinate rounding.
    fn native_position_at_parameter(
        endpoints: &[[ExactRational; 2]; 2],
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        let [start, end] = endpoints;
        Ok([
            start[0].try_add(&end[0].try_subtract(&start[0])?.try_product(parameter)?)?,
            start[1].try_add(&end[1].try_subtract(&start[1])?.try_product(parameter)?)?,
        ])
    }

    pub(super) fn native_bounds(
        &self,
        frame: GeographicFrame,
        interval: [f64; 2],
    ) -> Result<NativeAreaBounds> {
        let endpoints = self.native_curve_endpoints(frame)?;
        NativeAreaBounds::from_exact_endpoints([
            self.exact_native_position(&endpoints, interval[0])?,
            self.exact_native_position(&endpoints, interval[1])?,
        ])
    }

    /// Physical cover of the difference between an exact original position and
    /// its rounded probe. Zero also proves that the probe is on the source.
    pub(super) fn probe_position_error(
        &self,
        metric: &GeodesicMetric,
        local: f64,
        probe: Point,
    ) -> Result<f64> {
        metric.exact_normal_displacement_upper(&self.probe_angular_error(
            metric.frame,
            local,
            probe,
        )?)
    }

    fn probe_angular_error(
        &self,
        frame: GeographicFrame,
        local: f64,
        probe: Point,
    ) -> Result<ExactRational> {
        let endpoints = self.native_curve_endpoints(frame)?;
        native_position_angular_error(frame, self.exact_native_position(&endpoints, local)?, probe)
    }

    fn exact_angular_radius(
        &self,
        frame: GeographicFrame,
        interval: [f64; 2],
    ) -> Result<ExactRational> {
        let start_parameter = self.parameter(interval[0])?;
        let end_parameter = self.parameter(interval[1])?;
        let middle_parameter = self.parameter(f64::midpoint(interval[0], interval[1]))?;
        let left = middle_parameter.try_subtract(&start_parameter)?;
        let right = end_parameter.try_subtract(&middle_parameter)?;
        let reach = if left.try_cmp(&right)?.is_lt() {
            right
        } else {
            left
        };
        let (longitude, latitude) = match &self.curve {
            LinearCurve::Literal([start, end]) => (
                ExactRational::from_f64(end.x).try_subtract(&ExactRational::from_f64(start.x))?,
                ExactRational::from_f64(end.y).try_subtract(&ExactRational::from_f64(start.y))?,
            ),
            LinearCurve::Chart(edge) => {
                let start = edge.chart_position(0.0)?;
                let end = edge.chart_position(1.0)?;
                let retained = edge.retained_displacement();
                let longitude = ExactRational::from_f64(retained.endpoints()[1].get())
                    .try_subtract(&ExactRational::from_f64(retained.endpoints()[0].get()))?
                    .try_add(
                        &ExactRational::from_f64(frame.longitude().period()).try_product(
                            &ExactRational::from_dyadic(crate::geometry::ExactDyadic::from_i64(
                                retained.periods(),
                            )),
                        )?,
                    )?;
                (
                    longitude,
                    ExactRational::from_f64(end.y)
                        .try_subtract(&ExactRational::from_f64(start.y))?,
                )
            },
        };
        let extent = |delta: ExactRational, factor: f64| -> Result<ExactRational> {
            let scaled = delta
                .try_product(&reach)?
                .try_product(&ExactRational::from_f64(factor))?;
            let (numerator, denominator) = scaled.components();
            ExactRational::new(numerator.clone().abs(), denominator.clone())
        };
        let endpoints = self.native_curve_endpoints(frame)?;
        let first = self.exact_native_position(&endpoints, interval[0])?[1].clone();
        let last = self.exact_native_position(&endpoints, interval[1])?[1].clone();
        let zero = ExactRational::zero();
        let cosine = if (first.try_cmp(&zero)?.is_le() && last.try_cmp(&zero)?.is_ge())
            || (last.try_cmp(&zero)?.is_le() && first.try_cmp(&zero)?.is_ge())
        {
            ExactRational::one()
        } else {
            let magnitude = |value: &ExactRational| -> Result<ExactRational> {
                let (numerator, denominator) = value.components();
                ExactRational::new(numerator.clone().abs(), denominator.clone())
            };
            let first = magnitude(&first)?;
            let last = magnitude(&last)?;
            let nearest = if first.try_cmp(&last)?.is_le() {
                first
            } else {
                last
            };
            let pole = ExactRational::from_f64(frame.pole().abs());
            if nearest.try_cmp(&pole)?.is_ge() {
                ExactRational::zero()
            } else {
                let colatitude = pole
                    .try_subtract(&nearest)?
                    .try_product(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?;
                let angle = colatitude.round()?.max(0.0);
                let local_angle = (6.0 * GeodesicNumericalPolicy::SPHERICAL_LOCAL_RELATIVE).sqrt();
                if angle <= local_angle {
                    // sin(x) <= x; retain a tiny pole-relative factor before the
                    // longitude span and selected surface scale are applied.
                    colatitude
                } else {
                    const TRIGONOMETRIC_RELATIVE_ALLOWANCE: f64 = 64.0 * f64::EPSILON;
                    let allowance = (angle * TRIGONOMETRIC_RELATIVE_ALLOWANCE).next_up();
                    ExactRational::from_f64((angle.sin() + allowance).next_up().min(1.0))
                }
            }
        };
        let pi = ExactRational::from_f64(PI_UPPER);
        let longitude = extent(longitude, frame.longitude().radians_per_unit())?;
        let longitude = if longitude.try_cmp(&pi)?.is_gt() {
            pi.clone()
        } else {
            longitude
        };
        let angle = longitude
            .try_product(&cosine)?
            .try_add(&extent(latitude, frame.latitude_radians_per_unit())?)?;
        Ok(if angle.try_cmp(&pi)?.is_gt() {
            pi
        } else {
            angle
        })
    }

    /// Bound a selected section's physical half-width without narrowing its
    /// angular extent before applying the current surface scale.
    pub(super) fn physical_patch_cover(
        &self,
        metric: &GeodesicMetric,
        interval: [f64; 2],
    ) -> Result<f64> {
        let angle = self.exact_angular_radius(metric.frame, interval)?;
        metric.exact_normal_displacement_upper(&angle)
    }

    #[cfg(test)]
    pub(super) fn angular_radius(&self, frame: GeographicFrame, interval: [f64; 2]) -> Result<f64> {
        Ok(self
            .exact_angular_radius(frame, interval)?
            .round()?
            .next_up())
    }

    /// Search the same original window for every query. Threshold positives use
    /// attained metric samples plus source displacement; extremum intervals also
    /// retain backend allowances. Both keep the complete minimum lower bound.
    /// Return the governing written endpoint on a short, one-sided equator.
    fn equatorial_endpoint(
        &self,
        metric: &GeodesicMetric,
        point: Point,
    ) -> Result<Option<(Point, bool)>> {
        let LinearCurve::Literal([start, end]) = self.curve else {
            return Ok(None);
        };
        if point.y != 0.0
            || start.y != 0.0
            || end.y != 0.0
            || metric.frame != GeographicFrame::crs84()
            || !(0.0 < metric.geodesic.f && metric.geodesic.f < 0.5)
            || self.construction_angle.is_some()
            || ![point, start, end]
                .into_iter()
                .all(|record| (-180.0..180.0).contains(&record.x))
        {
            return Ok(None);
        }
        let [first, last] = &self.parameters;
        if !first.is_zero() || !last.is_one() {
            return Ok(None);
        }
        let longitude = ExactDyadic::from_f64(point.x);
        let a = ExactDyadic::from_f64(start.x).try_subtract(longitude.clone())?;
        let b = ExactDyadic::from_f64(end.x).try_subtract(longitude)?;
        let quarter = ExactDyadic::from_f64(90.0);
        // On the oblate equator, the short geodesic follows the equator
        // before the cut longitude (1-f)*180°. Keep the entire literal
        // interval strictly on one side of the query and inside that branch.
        if a.is_zero() || a.sign() != b.sign() {
            return Ok(None);
        }
        let (a, b) = (a.abs(), b.abs());
        if a.cmp(&quarter).is_ge() || b.cmp(&quarter).is_ge() {
            return Ok(None);
        }
        Ok(Some(if a.cmp(&b).is_le() {
            (start, false)
        } else {
            (end, true)
        }))
    }

    pub(super) fn nearest<const WITNESS: bool, const EXACT_CONTACT: bool, const THRESHOLD: bool>(
        &self,
        metric: &GeodesicMetric,
        point: Point,
        absolute_error: Option<f64>,
        scratch: &mut PointEdgeScratch,
    ) -> Result<(NearestDistanceBounds, Option<(ExactRational, bool)>)> {
        if EXACT_CONTACT
            && matches!(&self.curve, LinearCurve::Literal(_))
            && let Some(parameter) = self.literal_preimage(point, metric.frame)?
        {
            return Ok((
                NearestDistanceBounds::ZERO,
                WITNESS.then_some((parameter, true)),
            ));
        }
        if THRESHOLD && let Some((endpoint, end)) = self.equatorial_endpoint(metric, point)? {
            let distance =
                super::super::super::physical_point::point_distance(metric, point, endpoint)?;
            if distance > 0.0 {
                // There is no constructed witness or positioning error:
                // the same inverse as the written point pair decides the
                // threshold, at the practical accuracy of that kernel.
                return Ok((
                    NearestDistanceBounds {
                        estimate: distance,
                        lower: distance,
                        upper: distance,
                    },
                    WITNESS.then(|| {
                        (
                            if end {
                                ExactRational::one()
                            } else {
                                ExactRational::zero()
                            },
                            true,
                        )
                    }),
                ));
            }
        }
        if let (Some(radius), LinearCurve::Literal(source)) =
            (metric.spherical_radius(), &self.curve)
            && crate::geometry::same_topological_coordinate(source[0].y, source[1].y)
        {
            // On a sphere, among points on one latitude the point sharing
            // the query's longitude attains the meridional lower bound. The
            // original-source preimage proves that this point belongs to the
            // selected section; no rounded inverse or endpoint is substituted.
            let candidate = Point::new_raw_xy(point.x, source[0].y);
            if let Some(parameter) = PlanarGeographicPath::from_admitted(metric.frame, source)
                .physical_preimage_between(candidate, &self.parameters, &mut Unmetered)?
            {
                let wide = crate::crs::spherical_point_distance_wide(
                    metric.frame,
                    radius,
                    point,
                    candidate,
                )?;
                if wide.is_zero() {
                    return Ok((
                        NearestDistanceBounds::ZERO,
                        WITNESS.then_some((parameter, true)),
                    ));
                }
                let estimate = crate::geometry::round_nonnegative_distance(wide)?;
                let allowance = (64.0 * f64::EPSILON * estimate).next_up();
                return Ok((
                    NearestDistanceBounds {
                        estimate,
                        lower: (estimate - allowance).next_down().max(0.0),
                        upper: if THRESHOLD {
                            estimate
                        } else {
                            (estimate + allowance).next_up()
                        },
                    },
                    WITNESS.then_some((parameter, true)),
                ));
            }
        }
        if let (Some(radius), LinearCurve::Literal(source)) =
            (metric.spherical_radius(), &self.curve)
            && crate::geometry::same_topological_coordinate(source[0].x, source[1].x)
        {
            let latitude = ExactDyadic::from_f64(point.y)
                .try_product(&ExactDyadic::from_f64(
                    metric.frame.latitude_radians_per_unit(),
                ))?
                .abs();
            let small_angle = ExactDyadic::from_f64(f64::EPSILON.sqrt());
            if latitude.cmp(&small_angle).is_le() {
                let candidate = Point::new_raw_xy(source[0].x, point.y);
                if let Some(parameter) =
                    PlanarGeographicPath::from_admitted(metric.frame, source)
                        .physical_preimage_between(candidate, &self.parameters, &mut Unmetered)?
                {
                    let arc = match crate::geographic::NormalArc::from_admitted(metric.frame, &[
                        point, candidate,
                    ]) {
                        Ok(arc) => arc,
                        Err(error)
                            if matches!(
                                error.kind(),
                                crate::error::ErrorKind::Geometry(
                                    GeometryErrorKind::AntipodalSphericalEdge
                                )
                            ) =>
                        {
                            None
                        },
                        Err(error) => return Err(error),
                    };
                    if let Some(arc) = arc
                        && arc.angle().cmp(&small_angle).is_le()
                    {
                        // With |latitude| and same-latitude angular distance
                        // at most sqrt(epsilon), |longitude difference| is at
                        // most 2*sqrt(epsilon). The spherical meridian
                        // projection differs from this attained same-latitude
                        // distance by O(epsilon) relatively; 64 epsilon also
                        // covers the conditioned angle's numerical rounding.
                        let wide = arc
                            .angle()
                            .try_product(&ExactDyadic::from_f64(radius.get()))?;
                        let estimate = crate::geometry::round_nonnegative_distance(wide)?;
                        let allowance = (64.0 * f64::EPSILON * estimate).next_up();
                        return Ok((
                            NearestDistanceBounds {
                                estimate,
                                lower: (estimate - allowance).next_down().max(0.0),
                                upper: if THRESHOLD {
                                    estimate
                                } else {
                                    (estimate + allowance).next_up()
                                },
                            },
                            WITNESS.then_some((parameter, true)),
                        ));
                    }
                }
            }
        }
        let add_upper = |left: f64, right: f64| {
            if left == 0.0 {
                right
            } else if right == 0.0 {
                left
            } else {
                (left + right).next_up()
            }
        };
        let locally_sampled_sphere = metric.point_distance_policy(1.0).uses_local_sphere();
        let mut position_allowance = self.construction_allowance(metric)?;
        let mut allowance = position_allowance;
        if !locally_sampled_sphere {
            allowance = add_upper(
                metric.geodesic_numerical_policy().evaluation_allowance(8.0),
                allowance,
            );
        }
        // The final interval widens both sides. Give the shared point search
        // only the remaining gap, just as the normal-section provider does.
        let inner_error = |allowance: f64| {
            absolute_error.map(|error| {
                if allowance.is_finite() {
                    (error - 2.0 * allowance).max(0.0)
                } else {
                    error
                }
            })
        };
        let (result, source_parameters) = match &self.curve {
            LinearCurve::Literal(source) => {
                let path = PlanarGeographicPath::from_admitted(metric.frame, source);
                let window =
                    path.nearest_window_between(point, &self.parameters, &mut Unmetered)?;
                let ([start, end], longitude) = window.metric_interval(&mut Unmetered)?;
                let mut displacement: f64 = 0.0;
                for (parameter, rounded) in window.source_parameters().iter().zip([start, end]) {
                    let coordinates = path.source_coordinates_at(parameter, &mut Unmetered)?;
                    let angle = native_position_angular_error(metric.frame, coordinates, rounded)?;
                    displacement =
                        displacement.max(metric.exact_normal_displacement_upper(&angle)?);
                }
                allowance = add_upper(allowance, displacement);
                position_allowance = add_upper(position_allowance, displacement);
                let edge = ChartEdge::from_retained(start, end, metric.frame, longitude)?;
                (
                    metric.point_chart_query_with_accuracy::<WITNESS>(
                        point,
                        &edge,
                        f64::INFINITY,
                        inner_error(allowance),
                        scratch,
                    )?,
                    WITNESS.then(|| window.source_parameters().clone()),
                )
            },
            LinearCurve::Chart(edge) => {
                let rounded = [
                    self.parameters[0].round()?.clamp(0.0, 1.0),
                    self.parameters[1].round()?.clamp(0.0, 1.0),
                ];
                let represented = rounded.map(ExactRational::from_f64);
                if !self.parameters[0].try_cmp(&represented[0])?.is_eq()
                    || !self.parameters[1].try_cmp(&represented[1])?.is_eq()
                {
                    let endpoints = self.native_curve_endpoints(metric.frame)?;
                    let mut displacement: f64 = 0.0;
                    for (local, parameter) in [0.0, 1.0].into_iter().zip(&represented) {
                        let exact = self.exact_native_position(&endpoints, local)?;
                        let rounded = Self::native_position_at_parameter(&endpoints, parameter)?;
                        let angle = native_positions_angular_error(metric.frame, exact, rounded)?;
                        displacement =
                            displacement.max(metric.exact_normal_displacement_upper(&angle)?);
                    }
                    allowance = add_upper(allowance, displacement);
                    position_allowance = add_upper(position_allowance, displacement);
                }
                (
                    metric.point_chart_section_query_with_accuracy::<WITNESS>(
                        point,
                        edge,
                        rounded,
                        inner_error(allowance),
                        scratch,
                    )?,
                    WITNESS.then(|| self.parameters.clone()),
                )
            },
        };
        let minimum = match result {
            PointEdgeQueryResult::Minimum(value) => value,
            PointEdgeQueryResult::Excluded => return Ok((NearestDistanceBounds::EMPTY, None)),
            PointEdgeQueryResult::Within { .. }
            | PointEdgeQueryResult::Contact
            | PointEdgeQueryResult::Outside { .. }
            | PointEdgeQueryResult::OutsideZero { .. }
            | PointEdgeQueryResult::Unresolved { .. } => {
                unreachable!("an original-curve minimum query returns its surviving interval")
            },
        };
        if locally_sampled_sphere {
            allowance = add_upper(
                allowance,
                metric
                    .point_distance_policy(minimum.distance)
                    .evaluation_allowance(8.0),
            );
        }
        let parameter = source_parameters
            .map(|[start, end]| -> Result<(ExactRational, bool)> {
                use crate::geometry::PointEdgeSampleOrigin;
                let original_endpoint = matches!(&self.curve, LinearCurve::Literal(_));
                match minimum.origin {
                    PointEdgeSampleOrigin::Start => Ok((start, original_endpoint)),
                    PointEdgeSampleOrigin::End => Ok((end, original_endpoint)),
                    PointEdgeSampleOrigin::Interior => Ok((
                        start.try_add(
                            &end.try_subtract(&start)?
                                .try_product(&ExactRational::from_f64(minimum.parameter))?,
                        )?,
                        false,
                    )),
                }
            })
            .transpose()?;
        if !allowance.is_finite() {
            return Ok((NearestDistanceBounds::unknown(minimum.distance), parameter));
        }
        Ok((
            NearestDistanceBounds {
                estimate: minimum.distance,
                lower: (minimum.lower_bound - allowance).max(0.0),
                upper: if THRESHOLD {
                    metric
                        .point_distance_policy(minimum.distance)
                        .with_source_displacement(position_allowance)
                        .attained_upper(minimum.distance)
                } else {
                    (minimum.distance + allowance).next_up()
                },
            },
            parameter,
        ))
    }
}

pub(super) struct LinearSupport {
    pub(super) area_owner: LinearAreaOwner,
    pub(super) sections: Vec<LinearSection>,
    pub(super) points: Vec<Point>,
    /// Original endpoint images known to belong to selected Chart support.
    pub(super) chart_sites: Vec<Point>,
    /// Exact selected literal nodes backing rounded metric point candidates.
    literal_points: Option<Vec<ExactMetricNode>>,
    /// Exact selected Chart ports backing rounded metric point candidates.
    chart_point_coordinates: Option<Vec<[ExactRational; 2]>>,
    /// Original-source fields resolved at selected isolated nodes.
    literal_point_fields: Option<Vec<(crate::geometry::ZOrdinate, crate::geometry::MOrdinate)>>,
    pub(super) areas: Vec<NativeArea>,
    pub(super) full: bool,
    /// Curve prefix followed by isolated points, all in this immutable owner.
    pub(super) envelopes: Vec<ChartBox>,
    pub(super) index: Option<ChartEdgeBvh>,
    /// Original records retained independently of selected feature boundaries.
    source_catalog: Option<SourceCatalog>,
    /// Conservative native bounds of the literal input.
    literal_bounds: Option<crate::geometry::Bounds>,
    /// Per-feature-section original sites shared by every contributor endpoint
    /// set. Non-feature scopes retain no incidence summary.
    literal_feature_exemptions: Option<Vec<[Option<PointKey>; 2]>>,
}

pub(super) enum LinearAreaOwner {
    Literal(Option<ExactLocationIndex<AreaLocationLabels>>),
    /// Keep the full Chart complex out of the common literal support value.
    Chart(Box<SelectedChartComplex>),
}

impl LinearSupport {
    /// Metric support of immutable original affine edges, without selecting or
    /// constructing topology. Used by complete-window shortcut qualification.
    pub(super) fn original_walk(
        points: &[Point],
        chart: bool,
        frame: GeographicFrame,
    ) -> Result<Self> {
        let mut sections = Vec::with_capacity(points.len().saturating_sub(1));
        for pair in points.array_windows::<2>() {
            sections.push(LinearSection::original(*pair, chart, frame)?);
        }
        let isolated = if points.len() == 1 {
            points.to_vec()
        } else {
            Vec::new()
        };
        Self::finish(
            LinearAreaOwner::Literal(None),
            sections,
            isolated,
            Vec::new(),
            false,
            frame,
        )
    }
    /// A literal retained section is eligible when any original contributor is
    /// nonincident. The prepared common-endpoint set is the exact negation.
    #[expect(
        clippy::indexing_slicing,
        reason = "feature preparation records one exemption set per retained section"
    )]
    pub(super) fn literal_feature_section_eligible(&self, section: usize, site: Point) -> bool {
        !self
            .literal_feature_exemptions
            .as_ref()
            .expect("literal feature preparation retains contributor incidence")[section]
            .contains(&Some(PointKey::new(site)))
    }

    /// Native Q interfaces and a conservative source cover from their owner.
    ///
    /// Guard sides bound source work only. They are never nearest-target curves.
    pub(super) fn selected_chart_boundary(
        edges: Vec<ChartEdge>,
        native_edges: Vec<[[ExactRational; 2]; 2]>,
        bounds: crate::geometry::Bounds,
        frame: GeographicFrame,
    ) -> Result<Self> {
        let sections = edges
            .into_iter()
            .map(|edge| LinearSection {
                curve: LinearCurve::Chart(edge),
                chart_identity: None,
                parameters: [ExactRational::zero(), ExactRational::one()],
                construction_angle: None,
            })
            .collect();
        let area = NativeArea::from_edges_and_bounds(native_edges, bounds);
        Self::finish(
            LinearAreaOwner::Literal(None),
            sections,
            Vec::new(),
            vec![area],
            false,
            frame,
        )
    }

    /// Lend already selected native cycles to the physical curve/area adapters.
    ///
    /// Every listed side is the gap's own literal boundary, including physical
    /// images on other longitude sheets. No physical footprint is reselected.
    pub(super) fn selected_literal_cycles(
        cycles: &[Vec<crate::geometry::XY>],
        frame: GeographicFrame,
    ) -> Result<Self> {
        let mut sections = Vec::with_capacity(cycles.iter().map(Vec::len).sum());
        for cycle in cycles {
            for (&a, &b) in cycle
                .iter()
                .zip(cycle.iter().cycle().skip(1))
                .take(cycle.len())
            {
                if a == b {
                    continue;
                }
                sections.push(LinearSection {
                    curve: LinearCurve::Literal([a.point(), b.point()]),
                    chart_identity: None,
                    parameters: [ExactRational::zero(), ExactRational::one()],
                    construction_angle: None,
                });
            }
        }
        let area = NativeArea::from_cycles(cycles.iter().map(|cycle| {
            cycle
                .iter()
                .map(|point| {
                    [
                        ExactRational::from_f64(point.x),
                        ExactRational::from_f64(point.y),
                    ]
                })
                .collect()
        }))?;
        Self::finish(
            LinearAreaOwner::Literal(None),
            sections,
            Vec::new(),
            area.into_iter().collect(),
            false,
            frame,
        )
    }

    /// Numerically stored point for an isolated ID in this support.
    #[expect(
        clippy::indexing_slicing,
        reason = "isolated site IDs are issued from this support's point inventory"
    )]
    fn stored_point(&self, index: usize) -> Point {
        self.points[index]
    }

    /// Original Chart coordinates parallel to this support's stored points.
    #[expect(
        clippy::indexing_slicing,
        reason = "the exact Chart coordinates and stored points come from the same metric point pairs"
    )]
    const fn chart_point_at(
        coordinates: &[[ExactRational; 2]],
        index: usize,
    ) -> &[ExactRational; 2] {
        &coordinates[index]
    }

    /// An isolated source point and its original-sheet attainment.
    pub(super) fn source_point_probe(
        &self,
        frame: GeographicFrame,
        index: usize,
        require_covered: bool,
    ) -> Result<(Point, bool)> {
        if self.literal_points.is_some() {
            let [x, y] = self.literal_point_coordinates(index)?;
            let point = Point::new_raw_xy(x.round()?, y.round()?);
            let selected = require_covered
                && x.try_cmp(&ExactRational::from_f64(point.x))?.is_eq()
                && y.try_cmp(&ExactRational::from_f64(point.y))?.is_eq();
            Ok((point, selected))
        } else if let Some(coordinates) = &self.chart_point_coordinates {
            let point = self.stored_point(index);
            let selected = require_covered
                && native_position_angular_error(
                    frame,
                    Self::chart_point_at(coordinates, index).clone(),
                    point,
                )?
                .is_zero();
            Ok((point, selected))
        } else {
            Ok((self.stored_point(index), true))
        }
    }

    /// Two selected, representable sites for an enclosing-disk diameter bound.
    ///
    /// Coordinate extrema nominate candidates and unit-sphere separation chooses
    /// a useful pair. The circle owner measures that pair in the selected metric;
    /// neither the extrema nor angular separation supplies its diameter bound.
    pub(super) fn enclosing_seed_pair(
        &self,
        metric: &GeodesicMetric,
    ) -> Result<Option<[Point; 2]>> {
        let mut extrema: [Option<Point>; 4] = [None; 4];
        let mut include = |point: Point| {
            let coordinates = [point.x, point.x, point.y, point.y];
            for ((index, slot), coordinate) in extrema.iter_mut().enumerate().zip(coordinates) {
                let replace = slot.is_none_or(|current| {
                    let previous = if index < 2 { current.x } else { current.y };
                    if index % 2 == 0 {
                        coordinate < previous
                    } else {
                        coordinate > previous
                    }
                });
                if replace {
                    *slot = Some(point.to_xy());
                }
            }
        };
        for &point in &self.chart_sites {
            include(point);
        }
        for index in 0..self.points.len() {
            let (point, selected) = self.source_point_probe(metric.frame, index, true)?;
            if selected {
                include(point);
            }
        }
        for section in &self.sections {
            if section.has_selected_literal_interval() {
                for local in [0.0, 1.0] {
                    let (point, selected) = section.source_probe(metric.frame, local, true)?;
                    if selected.is_some() {
                        include(point);
                    }
                }
            }
        }
        let unit = crate::crs::SphereRadius::new(1.0).expect("unit radius is positive");
        let mut best = None;
        for (index, left) in extrema.iter().enumerate() {
            let Some(&left) = left.as_ref() else {
                continue;
            };
            for &right in extrema.iter().skip(index.wrapping_add(1)).flatten() {
                let distance =
                    crate::crs::spherical_point_distance_wide(metric.frame, unit, left, right)?;
                if best
                    .as_ref()
                    .is_none_or(|(_, previous): &([Point; 2], ExactDyadic)| {
                        distance.cmp(previous).is_gt()
                    })
                {
                    best = Some(([left, right], distance));
                }
            }
        }
        Ok(best.map(|(pair, _)| pair))
    }

    /// Cover the rounding displacement of a selected isolated source point.
    pub(super) fn point_position_error(
        &self,
        metric: &GeodesicMetric,
        index: usize,
        probe: Point,
    ) -> Result<f64> {
        let coordinates = if self.literal_points.is_some() {
            self.literal_point_coordinates(index)?
        } else if let Some(coordinates) = &self.chart_point_coordinates {
            Self::chart_point_at(coordinates, index).clone()
        } else {
            return Ok(0.0);
        };
        let angle = native_position_angular_error(metric.frame, coordinates, probe)?;
        metric.exact_normal_displacement_upper(&angle)
    }

    /// Conservative native longitude span used to orient a minimum search.
    pub(super) fn literal_longitude_span(&self) -> f64 {
        self.literal_bounds
            .map_or(0.0, |bounds| bounds.maxx() - bounds.minx())
    }

    /// Find an exact original-sheet preimage in the selected literal area.
    pub(super) fn literal_area_preimage(
        &self,
        coordinates: [ExactRational; 2],
        frame: GeographicFrame,
    ) -> Result<Option<[ExactRational; 2]>> {
        let LinearAreaOwner::Literal(Some(locator)) = &self.area_owner else {
            return Ok(None);
        };
        if let Some(bounds) = self.literal_bounds {
            locator.geographic_preimage_bounded(frame, coordinates, bounds)
        } else {
            locator.geographic_preimage_exact(frame, coordinates)
        }
    }

    /// Publish one target witness in the original literal source scope.
    pub(super) fn resolve_literal_witness(
        &self,
        witness: super::target::LinearNearestWitness,
        axes: crate::geometry::CoordinateAxes,
        metric: &GeodesicMetric,
    ) -> Result<Point> {
        use super::target::LinearNearestWitness;
        match witness {
            LinearNearestWitness::Area([x, y]) => {
                let point = Point::new_raw_xy(x.round()?, y.round()?);
                self.resolve_literal_coordinate([x, y], point, axes, true)
            },
            LinearNearestWitness::Section {
                index,
                parameter,
                exact,
            } => self.resolve_literal_section(index, &parameter, axes, metric, exact),
            LinearNearestWitness::Point(index) => self.resolve_literal_point(index, axes),
        }
    }

    /// Resolve one literal section sample against all original carrier owners.
    ///
    /// Absolute-sheet rounding must fit the measuring policy's existing useful
    /// fidelity. A parallel may instead publish an equivalent represented site
    /// inside its selected interval; its fields resolve at that actual source
    /// position. An unrepresentable witness does not change the metric result.
    pub(super) fn resolve_literal_section(
        &self,
        section: usize,
        parameter: &ExactRational,
        axes: crate::geometry::CoordinateAxes,
        metric: &GeodesicMetric,
        exact: bool,
    ) -> Result<Point> {
        let section = self
            .sections
            .get(section)
            .expect("witness section belongs to this selected support");
        let LinearCurve::Literal(source) = &section.curve else {
            unreachable!("literal proximity uses literal selected sections")
        };
        let mut work = Unmetered;
        let path = PlanarGeographicPath::from_admitted(metric.frame, source);
        let mut point = path.source_position_at(parameter, &mut work)?;
        let mut coordinates = path.source_coordinates_at(parameter, &mut work)?;
        let angle = native_position_angular_error(metric.frame, coordinates.clone(), point)?;
        let displacement = metric.exact_normal_displacement_upper(&angle)?;
        let in_selected_interval =
            if crate::geometry::same_topological_coordinate(source[0].y, source[1].y) {
                let first =
                    path.source_coordinates_at(&section.parameters[0], &mut work)?[0].clone();
                let second =
                    path.source_coordinates_at(&section.parameters[1], &mut work)?[0].clone();
                let (lower, upper) = if first.try_cmp(&second)?.is_le() {
                    (&first, &second)
                } else {
                    (&second, &first)
                };
                let longitude = ExactRational::from_f64(point.x);
                longitude.try_cmp(lower)?.is_ge() && longitude.try_cmp(upper)?.is_le()
            } else {
                true
            };
        if !in_selected_interval || displacement > metric.geodesic_numerical_policy().minimum_gap()
        {
            // Publication must not replace the attained physical site with a
            // distant rounded absolute alias. Parallel ties may have another
            // represented spelling inside the same selected original interval.
            let parameter = path
                .represented_witness_parameter_between(parameter, &section.parameters, &mut work)?
                .ok_or_else(|| {
                    GeometryErrorKind::unrepresentable_output("literal source witness")
                })?;
            point = path.source_position_at(&parameter, &mut work)?;
            coordinates = path.source_coordinates_at(&parameter, &mut work)?;
        }
        if !axes.has_z() && !axes.has_m() {
            return Ok(point);
        }
        self.resolve_literal_coordinate(coordinates, point, axes, exact)
    }

    /// Resolve the original contributors to one exact source-plane position.
    pub(super) fn resolve_literal_coordinate(
        &self,
        coordinates: [ExactRational; 2],
        point: Point,
        axes: crate::geometry::CoordinateAxes,
        exact: bool,
    ) -> Result<Point> {
        let Some(catalog) = &self.source_catalog else {
            return Ok(point);
        };
        catalog.resolve_literal_position(coordinates, point, axes, exact)
    }

    /// Resolve an isolated selected point from its original vertex records.
    pub(super) fn resolve_literal_point(
        &self,
        index: usize,
        axes: crate::geometry::CoordinateAxes,
    ) -> Result<Point> {
        let coordinates = self.literal_point_coordinates(index)?;
        let point = Point::new_raw_xy(coordinates[0].round()?, coordinates[1].round()?);
        if let Some(fields) = &self.literal_point_fields {
            let &(z, m) = fields
                .get(index)
                .expect("selected point fields remain parallel to selected nodes");
            return Ok(Point::new_raw_axes(
                point.x,
                point.y,
                if axes.has_z() {
                    z
                } else {
                    crate::geometry::ZOrdinate(None)
                },
                if axes.has_m() {
                    m
                } else {
                    crate::geometry::MOrdinate(None)
                },
            ));
        }
        self.resolve_literal_coordinate(coordinates, point, axes, true)
    }

    /// Exact source-plane coordinates of a selected literal point.
    pub(super) fn literal_point_coordinates(&self, index: usize) -> Result<[ExactRational; 2]> {
        let node = self
            .literal_points
            .as_ref()
            .and_then(|points| points.get(index))
            .expect("literal point identity belongs to this selected support");
        let [x, y, w] = node.homogeneous();
        Ok([
            ExactRational::new(x.clone(), w.clone())?,
            ExactRational::new(y.clone(), w.clone())?,
        ])
    }

    /// Visit selected literal sites and section endpoints before rounding.
    ///
    /// Isolated sites and both endpoints of each retained straight section
    /// bound every coordinate of the bounded selected support, including areas.
    pub(super) fn visit_literal_vertices(
        &self,
        frame: GeographicFrame,
        mut visit: impl FnMut([ExactRational; 2]) -> Result<()>,
    ) -> Result<()> {
        for index in 0..self.points.len() {
            visit(self.literal_point_coordinates(index)?)?;
        }
        for section in &self.sections {
            for parameter in section.original_parameters() {
                visit(section.literal_coordinates(parameter, frame)?)?;
            }
        }
        Ok(())
    }

    /// Compare an exact selected literal node with another physical location.
    pub(super) fn literal_point_matches(
        &self,
        index: usize,
        [query_x, query_y]: &[ExactRational; 2],
        frame: GeographicFrame,
    ) -> Result<bool> {
        let [x, y] = self.literal_point_coordinates(index)?;
        let pole = ExactRational::from_f64(frame.pole().abs());
        let south = ExactRational::from_f64(-frame.pole().abs());
        let clamp = |latitude: &ExactRational| -> Result<ExactRational> {
            if latitude.try_cmp(&pole)?.is_gt() {
                Ok(pole.clone())
            } else if latitude.try_cmp(&south)?.is_lt() {
                Ok(south.clone())
            } else {
                Ok(latitude.clone())
            }
        };
        let y = clamp(&y)?;
        let query_y = clamp(query_y)?;
        if !y.try_cmp(&query_y)?.is_eq() {
            return Ok(false);
        }
        if y.try_cmp(&pole)?.is_eq() || y.try_cmp(&south)?.is_eq() {
            return Ok(true);
        }
        let difference = x.try_subtract(query_x)?;
        let (residual, _) = split_rational_native_site_with_work(
            &difference,
            frame.longitude().period(),
            frame.longitude().half_period(),
            &mut Unmetered,
        )?;
        Ok(residual.is_zero())
    }

    pub(super) fn build(
        shape: &Shape,
        domain: TopologyDomain,
        metric: &GeodesicMetric,
    ) -> Result<Self> {
        match domain {
            TopologyDomain::Cartesian => Self::literal(shape, metric.frame),
            TopologyDomain::Chart(frame) => Self::chart(shape, frame),
            TopologyDomain::Spherical(_) => {
                unreachable!("normal-sphere sources use their canonical normal adapter")
            },
        }
    }

    fn literal(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Self::literal_with_sources::<false>(shape, frame, false)
    }

    /// Build selected support, retaining fields and source-area patches when needed.
    pub(super) fn literal_with_sources<const TARGET_ONLY: bool>(
        shape: &Shape,
        frame: GeographicFrame,
        retain_sources: bool,
    ) -> Result<Self> {
        Self::literal_with_feature_sites::<TARGET_ONLY>(shape, frame, retain_sources, None)
    }

    /// Prepare one literal canonical scope and extract its admitted original
    /// sites before dropping the partition. The ordinary source resolver owns
    /// fields independently of the feature-selection rule.
    pub(super) fn literal_with_feature_sites<const TARGET_ONLY: bool>(
        shape: &Shape,
        frame: GeographicFrame,
        retain_sources: bool,
        sites: Option<(&mut Vec<Point>, crate::geometry::CoordinateAxes)>,
    ) -> Result<Self> {
        let inventory = if retain_sources {
            ExactSourceInventory::from_rows([shape.into()].into_iter())?
        } else {
            ExactSourceInventory::from_rows_xy([shape.into()].into_iter())?
        };
        let partition = inventory.partition_without_budget()?;
        let features = sites.is_some();
        let mut support = if features {
            inventory.metric_feature_support(&partition)?
        } else {
            inventory.metric_support(&partition, AreaLocationStrategy::PersistentSlabs)?
        };
        if let Some((sites, axes)) = sites {
            *sites = inventory.original_feature_sites(&partition, axes)?;
        }
        let point_fields = if retain_sources && !features {
            let axes = shape.axes();
            let context = crate::geometry::SourceArcContext::cartesian();
            let mut scratch = SourceRecordScratch::new(&inventory, &partition, axes);
            Some(
                support
                    .points
                    .iter()
                    .map(|node| {
                        inventory.resolve_source_arrangement_ordinates(
                            &partition,
                            node.node_id(),
                            axes,
                            &context,
                            None,
                            &mut scratch,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?,
            )
        } else {
            None
        };
        let mut groups = BTreeMap::new();
        for span in &support.spans {
            let mut parameters = [
                ExactRational::new(
                    span.start_parameter[0].clone(),
                    span.start_parameter[1].clone(),
                )?,
                ExactRational::new(span.end_parameter[0].clone(), span.end_parameter[1].clone())?,
            ];
            if parameters[0].try_cmp(&parameters[1])?.is_gt() {
                parameters.swap(0, 1);
            }
            let key = [
                span.source.start.x.to_bits(),
                span.source.start.y.to_bits(),
                span.source.end.x.to_bits(),
                span.source.end.y.to_bits(),
            ];
            let exemptions = features.then(|| {
                inventory.feature_endpoint_exemptions(&partition, span.native_span as usize)
            });
            groups
                .entry((key, exemptions))
                .or_insert_with(Vec::new)
                .push(LinearSection {
                    curve: LinearCurve::Literal([
                        Point::new_raw_xy(span.source.start.x, span.source.start.y),
                        Point::new_raw_xy(span.source.end.x, span.source.end.y),
                    ]),
                    chart_identity: None,
                    parameters,
                    construction_angle: None,
                });
        }
        drop(partition);
        let mut sections = Vec::with_capacity(groups.len());
        let mut feature_exemptions = features.then(|| Vec::with_capacity(groups.len()));
        for ((_, exemptions), group) in groups {
            let start = sections.len();
            merge_section_group(&mut sections, group)?;
            if let Some(incidence) = &mut feature_exemptions {
                incidence.extend(std::iter::repeat_n(
                    exemptions.expect("feature group retains its endpoint exemptions"),
                    sections.len().wrapping_sub(start),
                ));
            }
        }
        let coordinate = |[x, y, w]: &[ExactDyadic; 3]| -> Result<[ExactRational; 2]> {
            Ok([
                ExactRational::new(x.clone(), w.clone())?,
                ExactRational::new(y.clone(), w.clone())?,
            ])
        };
        let points = support
            .points
            .iter()
            .map(|node| {
                let [x, y] = coordinate(node.homogeneous())?;
                let (native, _) = split_rational_native_site_with_work(
                    &x,
                    frame.longitude().period(),
                    frame.longitude().half_period(),
                    &mut Unmetered,
                )?;
                let x = frame
                    .longitude()
                    .canonicalize(native.round()?)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                Ok(Point::new_raw_xy(x.get(), y.round()?))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut areas = Vec::new();
        if !TARGET_ONLY {
            areas.reserve(support.faces.len());
            for face in &support.faces {
                let cycles = face
                    .iter()
                    .map(|cycle| {
                        cycle
                            .iter()
                            .map(|node| coordinate(node.homogeneous()))
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                if let Some(area) = NativeArea::from_cycles(cycles)? {
                    areas.push(area);
                }
            }
        }
        let mut result = Self::finish(
            LinearAreaOwner::Literal(
                support
                    .area_location_cells
                    .take()
                    .map(ExactLocationIndex::from_cells),
            ),
            sections,
            points,
            areas,
            false,
            frame,
        )?;
        if retain_sources {
            result.source_catalog = Some(inventory.into_source_catalog());
        }
        result.literal_points = Some(support.points);
        result.literal_point_fields = point_fields;
        result.literal_bounds = shape.bounds();
        result.literal_feature_exemptions = feature_exemptions;
        Ok(result)
    }

    pub(super) fn chart(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Self::chart_features(shape, frame, false)
    }

    pub(super) fn chart_features(
        shape: &Shape,
        frame: GeographicFrame,
        features: bool,
    ) -> Result<Self> {
        let complex = SelectedChartComplex::build(shape, frame)?;
        let selected = complex.metric_sections()?;
        // Keep each selected native span: its endpoint correspondence bounds
        // every interpolated source witness. Merging projected windows can
        // hide an unselected gap between different spans.
        let mut groups: BTreeMap<u32, Vec<LinearSection>> = BTreeMap::new();
        let mut chart_sites = BTreeMap::new();
        for section in selected {
            let [start, end] = section.source;
            for (node, parameter) in section.nodes.iter().zip(&section.parameters) {
                if let Some(node) = node {
                    let point = if parameter.is_zero() { start } else { end };
                    chart_sites
                        .entry(*node)
                        .or_insert_with(|| Point::new_raw_xy(point.x, point.y));
                }
            }
            let edge = ChartEdge::from_retained(start, end, frame, section.longitude)?;
            let mut selected_section = LinearSection {
                curve: LinearCurve::Chart(edge),
                chart_identity: features.then_some((section.span, section.nodes)),
                parameters: section.parameters,
                construction_angle: None,
            };
            let endpoints = selected_section.native_curve_endpoints(frame)?;
            let mut lifts = Vec::with_capacity(2);
            for (local, native) in [0.0, 1.0].into_iter().zip(section.native_endpoints) {
                let source = selected_section.exact_native_position(&endpoints, local)?;
                let longitude_delta = source[0].try_subtract(&native[0])?;
                let (_, lift) = split_rational_native_site_with_work(
                    &longitude_delta,
                    frame.longitude().period(),
                    frame.longitude().half_period(),
                    &mut Unmetered,
                )?;
                lifts.push(lift);
                let angle = native_positions_angular_error(frame, source, native)?;
                if angle.sign() != ExactSign::Zero
                    && selected_section
                        .construction_angle
                        .as_ref()
                        .map_or(Ok(true), |current| {
                            angle.try_cmp(current).map(std::cmp::Ordering::is_gt)
                        })?
                {
                    selected_section.construction_angle = Some(Box::new(angle));
                }
            }
            let [first_lift, second_lift]: [ExactDyadic; 2] = lifts
                .try_into()
                .expect("each selected native atom has two ports");
            if first_lift.cmp(&second_lift).is_ne() {
                // Different longitude lifts do not bound the interpolated
                // correspondence; the full surface remains a valid cover.
                selected_section.construction_angle =
                    Some(Box::new(ExactRational::from_f64(PI_UPPER)));
            }
            groups
                .entry(section.root)
                .or_default()
                .push(selected_section);
        }
        let sections = groups.into_values().flatten().collect();
        let (points, point_coordinates): (Vec<_>, Vec<_>) =
            complex.metric_points().into_iter().unzip();
        let mut areas = Vec::new();
        for patch in complex.region_patches() {
            let patch = patch?;
            let positions = patch
                .ports()
                .map(|(_, port)| port.native().clone().map(ExactRational::from_dyadic))
                .collect::<Vec<_>>();
            let cycles = patch
                .loops()
                .map(|(_, walk)| {
                    walk.map(|side| {
                        let [source, _] = side.ports();
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the patch loop and position column use the same local ports"
                        )]
                        let position = &positions[source as usize];
                        (
                            position.clone(),
                            side.world_dart()
                                .is_some_and(|dart| complex.is_constraint(dart)),
                        )
                    })
                    .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            if let Some(area) = NativeArea::from_marked_cycles(cycles)? {
                areas.push(area);
            }
        }
        let full = complex.has_full_area();
        let mut support = Self::finish(
            LinearAreaOwner::Chart(Box::new(complex)),
            sections,
            points,
            areas,
            full,
            frame,
        )?;
        support.chart_sites = chart_sites.into_values().collect();
        support.chart_point_coordinates = Some(point_coordinates);
        Ok(support)
    }

    pub(super) fn finish(
        area_owner: LinearAreaOwner,
        sections: Vec<LinearSection>,
        points: Vec<Point>,
        areas: Vec<NativeArea>,
        full: bool,
        frame: GeographicFrame,
    ) -> Result<Self> {
        let mut envelopes = Vec::with_capacity(sections.len().saturating_add(points.len()));
        for section in &sections {
            envelopes.push(physical_box(
                section.native_bounds(frame, [0.0, 1.0])?,
                frame,
            )?);
        }
        for &point in &points {
            envelopes.push(physical_box(
                NativeAreaBounds {
                    x: [point.x; 2],
                    y: [point.y; 2],
                },
                frame,
            )?);
        }
        let index = ChartEdgeBvh::from_boxes(&envelopes);
        Ok(Self {
            area_owner,
            sections,
            points,
            chart_sites: Vec::new(),
            literal_points: None,
            chart_point_coordinates: None,
            literal_point_fields: None,
            areas,
            full,
            envelopes,
            index,
            source_catalog: None,
            literal_bounds: None,
            literal_feature_exemptions: None,
        })
    }

    /// Curve window at a section ID issued by this support.
    #[expect(
        clippy::indexing_slicing,
        reason = "witness and patch section IDs name this support's immutable section census"
    )]
    pub(super) fn section(&self, section: usize) -> &LinearSection {
        &self.sections[section]
    }

    /// A point's represented source position, after separating the section prefix.
    #[expect(
        clippy::indexing_slicing,
        reason = "the support's index includes exactly these points after its complete section prefix"
    )]
    pub(super) fn point_site(&self, point: usize) -> Point {
        self.points[point]
    }

    /// Conservative bound for an index site, including point indices after the curve prefix.
    #[expect(
        clippy::indexing_slicing,
        reason = "index sites are created from this same immutable envelope column"
    )]
    pub(super) fn envelope(&self, site: usize) -> ChartBox {
        self.envelopes[site]
    }

    /// Bounds and exact cover of an area patch's original area component.
    #[expect(
        clippy::indexing_slicing,
        reason = "area patches name existing area components of this support"
    )]
    pub(super) fn area(&self, area: usize) -> &NativeArea {
        &self.areas[area]
    }

    pub(super) const fn empty(&self) -> bool {
        !self.full
            && self.sections.is_empty()
            && self.points.is_empty()
            && self.areas.is_empty()
            && !matches!(&self.area_owner, LinearAreaOwner::Literal(Some(_)))
    }
}

/// Angular cover between an exact native position and its published probe.
fn native_position_angular_error(
    frame: GeographicFrame,
    position: [ExactRational; 2],
    probe: Point,
) -> Result<ExactRational> {
    let [longitude, latitude] = position;
    let north = ExactRational::from_f64(frame.pole().abs());
    let south = ExactRational::from_f64(-frame.pole().abs());
    if latitude.try_cmp(&ExactRational::from_f64(probe.y))?.is_eq()
        && (latitude.try_cmp(&north)?.is_eq() || latitude.try_cmp(&south)?.is_eq())
    {
        return Ok(ExactRational::zero());
    }
    native_positions_angular_error(frame, [longitude, latitude], [
        ExactRational::from_f64(probe.x),
        ExactRational::from_f64(probe.y),
    ])
}

/// Angular cover between two exact native positions.
fn native_positions_angular_error(
    frame: GeographicFrame,
    [longitude, latitude]: [ExactRational; 2],
    [probe_longitude, probe_latitude]: [ExactRational; 2],
) -> Result<ExactRational> {
    let difference = longitude.try_subtract(&probe_longitude)?;
    let (longitude, _) = split_rational_native_site_with_work(
        &difference,
        frame.longitude().period(),
        frame.longitude().half_period(),
        &mut Unmetered,
    )?;
    let magnitude = |difference: &ExactRational| -> Result<ExactRational> {
        let (numerator, denominator) = difference.components();
        ExactRational::new(numerator.clone().abs(), denominator.clone())
    };
    magnitude(&longitude)?
        .try_product(&ExactRational::from_f64(
            frame.longitude().radians_per_unit(),
        ))?
        .try_add(
            &magnitude(&latitude.try_subtract(&probe_latitude)?)?
                .try_product(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?,
        )
}

/// Merge connected windows only after the owner has grouped all interpretation
/// and eligibility metadata. Never broaden eligibility across a merge.
fn merge_section_group(
    merged: &mut Vec<LinearSection>,
    mut sections: Vec<LinearSection>,
) -> Result<()> {
    try_sort_by(&mut sections, |left, right| {
        left.parameters[0].try_cmp(&right.parameters[0])
    })?;
    let mut current: Option<LinearSection> = None;
    for next in sections {
        if let Some(previous) = current.as_mut() {
            if next.parameters[0].try_cmp(&previous.parameters[1])?.is_le() {
                if next.parameters[1].try_cmp(&previous.parameters[1])?.is_gt() {
                    previous.parameters[1] = next.parameters[1].clone();
                }
                if let Some(angle) = next.construction_angle {
                    let replace = previous
                        .construction_angle
                        .as_ref()
                        .map_or(Ok(true), |current| {
                            angle.try_cmp(current).map(std::cmp::Ordering::is_gt)
                        })?;
                    if replace {
                        previous.construction_angle = Some(angle);
                    }
                }
                continue;
            }
            merged.push(
                current
                    .take()
                    .expect("the current group has a selected interval"),
            );
        }
        current = Some(next);
    }
    merged.extend(current);
    Ok(())
}

pub(super) fn physical_box(bounds: NativeAreaBounds, frame: GeographicFrame) -> Result<ChartBox> {
    let coordinate = |x, y| {
        frame
            .to_geodesic_xy(x, y)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    };
    let (left, latitude0) = coordinate(bounds.x[0], bounds.y[0])?;
    let (right, latitude1) = coordinate(bounds.x[1], bounds.y[1])?;
    let south = latitude0.min(latitude1).next_down().max(-90.0);
    let north = latitude0.max(latitude1).next_up().min(90.0);
    let (west, east) = if bounds.x[1] - bounds.x[0] >= frame.longitude().period()
        || south <= -90.0
        || north >= 90.0
    {
        (-180.0, 180.0)
    } else if frame.longitude_orientation_sign() > 0.0 {
        (left.next_down().max(-180.0), right.next_up().min(180.0))
    } else {
        (right.next_down().max(-180.0), left.next_up().min(180.0))
    };
    Ok(ChartBox {
        west,
        south,
        east,
        north,
    })
}
