use super::output::{OutputColumns, SegmentSourceEllipsoid};
use super::plan::Route;
use super::routes::point_from_xy;
use super::*;
use crate::geometry::ordinates::{RootMetricState, SourceFraction, resolve_source_root};
use crate::geometry::tessellation::exact::ExactRational;
use crate::work::Unmetered;
pub(super) struct Chart<'a> {
    pub(super) geodesic: &'a geographiclib_rs::Geodesic,
    pub(super) frame: GeographicFrame,
    pub(super) source_geodesic: Option<&'a SegmentSourceEllipsoid>,
}

impl<'metric> Chart<'metric> {
    fn emission<'source>(
        &self,
        segment: Segment,
        length: f64,
        pieces: usize,
        source: &'source CoordSeq,
        source_segment: usize,
    ) -> Result<ChartEmission<'source, 'metric>> {
        let edge = crate::crs::ChartEdge::new(
            point_from_xy(segment.start),
            point_from_xy(segment.end),
            self.frame,
        )?;
        Ok(ChartEmission {
            source,
            source_segment,
            edge,
            geodesic: self.geodesic,
            source_geodesic: self.source_geodesic,
            length,
            pieces,
        })
    }
}

struct ChartEmission<'source, 'metric> {
    source: &'source CoordSeq,
    source_segment: usize,
    edge: crate::crs::ChartEdge,
    geodesic: &'metric geographiclib_rs::Geodesic,
    source_geodesic: Option<&'metric SegmentSourceEllipsoid>,
    length: f64,
    pieces: usize,
}

impl ChartEmission<'_, '_> {
    #[expect(
        clippy::float_cmp,
        reason = "source parameters are exact binary64 vertices of the emitted chain"
    )]
    fn emit(
        &self,
        output: &mut OutputColumns,
        budget: &ExpansionBudget,
        planned_generated: usize,
        refined_generated: &mut usize,
    ) -> Result<()> {
        let source_start = self.source.nth_coord(self.source_segment);
        let source_end = self.source.nth_coord(self.source_segment.wrapping_add(1));
        let source = [source_start, source_end];
        let axes = self.source.axes();
        let original = self
            .source_geodesic
            .filter(|_| axes.has_z() || axes.has_m())
            .map(SegmentSourceEllipsoid::get)
            .transpose()?;
        let source_geodesic = original.unwrap_or(self.geodesic);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(
            source_geodesic,
            0,
            self.edge.frame(),
        );
        let source_length = if original.is_some() {
            Some(self.edge.length(source_geodesic)?)
        } else {
            Some(self.length)
        };
        let mut metric_state = RootMetricState::from_admitted_edge(&self.edge, source_length);
        let mut work = Unmetered;
        let mut previous_parameter = 0.0;
        let mut last_emitted_parameter = None;
        for step in 1..=self.pieces {
            let fraction = step as f64 / self.pieces as f64;
            let station = if step < self.pieces && !self.edge.is_parallel() {
                Some(
                    self.edge
                        .locate_t(self.length * fraction, self.length, self.geodesic)?,
                )
            } else {
                None
            };
            let parameter = if step == self.pieces {
                1.0
            } else if self.edge.is_parallel() {
                fraction
            } else {
                station
                    .expect("nonparallel interior station was measured")
                    .parameter()
            };
            if parameter <= previous_parameter || (step < self.pieces && parameter >= 1.0) {
                return Err(GeometryErrorKind::unrepresentable_output("segmentize"));
            }
            self.edge.publish_source_interval(
                source_start,
                source_end,
                previous_parameter,
                parameter,
                |parameter| self.edge.chart_position(parameter),
                |parameter, point, refined| {
                    if parameter == 0.0
                        || parameter == 1.0
                        || last_emitted_parameter == Some(parameter)
                    {
                        return Ok(());
                    }
                    if !(point.x.is_finite() && point.y.is_finite()) {
                        return Err(GeometryErrorKind::message(
                            "chart-edge subdivision calculation produced a non-finite coordinate",
                        ));
                    }
                    let chart_parameter = ExactRational::from_f64(parameter);
                    // Only the unchanged station shares the inverse solve's measured
                    // arclength; representability refinements retain their own request.
                    let mut fraction_slot = if original.is_none()
                        && !refined
                        && (axes.has_z() || axes.has_m())
                    {
                        station
                            .and_then(|station| station.fraction_at(parameter, self.length))
                            .map(SourceFraction::FromStart)
                    } else {
                        None
                    };
                    let metric_access = || Ok(&metric);
                    let ordinates = resolve_source_root(
                        self.edge.frame(),
                        &source,
                        self.edge.retained_displacement(),
                        &chart_parameter,
                        axes,
                        Some(&metric_access),
                        &mut metric_state,
                        &mut fraction_slot,
                        &mut work,
                    )?;
                    if refined {
                        let additional = refined_generated
                            .checked_add(1)
                            .ok_or(crate::error::ResourceError::SizeOverflow)?;
                        let requested = planned_generated
                            .checked_add(additional)
                            .ok_or(crate::error::ResourceError::SizeOverflow)?;
                        budget.check_additional(requested)?;
                        *refined_generated = additional;
                    }
                    output.push_point(Point::new_axes(
                        point.x,
                        point.y,
                        crate::geometry::ZOrdinate(ordinates.z.value()),
                        crate::geometry::MOrdinate(ordinates.m.value()),
                    )?)?;
                    last_emitted_parameter = Some(parameter);
                    Ok(())
                },
                "segmentize",
            )
            .map_err(|error| {
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::UnrepresentableOutput {
                            operation: "computed edge",
                            ..
                        }
                    )
                ) {
                    GeometryErrorKind::unrepresentable_output("segmentize")
                } else {
                    error
                }
            })?;
            previous_parameter = parameter;
        }
        Ok(())
    }
}

impl Route for Chart<'_> {
    type Solution = f64;

    fn solve(&self, segment: Segment, _target: Target) -> Result<(f64, Self::Solution)> {
        let edge = crate::crs::ChartEdge::new(
            point_from_xy(segment.start),
            point_from_xy(segment.end),
            self.frame,
        )?;
        let length = edge.length(self.geodesic)?;
        Ok((length, length))
    }

    fn interior(
        &mut self,
        segment: Segment,
        length: Self::Solution,
        pieces: usize,
        source: &CoordSeq,
        source_segment: usize,
        output: &mut OutputColumns,
        budget: &ExpansionBudget,
        planned_generated: usize,
        refined_generated: &mut usize,
    ) -> Result<()> {
        self.emission(segment, length, pieces, source, source_segment)?
            .emit(output, budget, planned_generated, refined_generated)
    }

    fn measure(&self, segment: Segment) -> Result<f64> {
        crate::crs::ChartEdge::new(
            point_from_xy(segment.start),
            point_from_xy(segment.end),
            self.frame,
        )?
        .length(self.geodesic)
    }
}
