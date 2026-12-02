//! Physical-image access to one canonical selected Cartesian construction.
//!
//! Original literal operands are composed once by `ExactSourceInventory`.
//! Queries borrow its exact support and labelled location index; longitude
//! phases never become new source geometry or a wrapped polygon fill.

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::lonlat::normalize_accepted_geographic_latitudes_in_frame;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::overlay::{
    AreaLocationStrategy, ExactMetricSpan, ExactMetricSupport, ExactSourceInventory,
};
use crate::geometry::point_location::{
    AreaLocationLabels, ExactLocationIndex, PeriodicBoundaryActivity, PeriodicImageBoundary,
    PeriodicPlanarImageQuery,
};
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::{Bounds, ExactGeographicRectangleLocation, ExactRational, Loc, Point, Shape};
use crate::work::Unmetered;

/// Whole-interval activity in a periodic physical image.
pub(crate) type PlanarImageActivity = PeriodicBoundaryActivity;
type Position = [ExactRational; 2];

/// One selected literal construction; Full has no coordinate scaffold.
pub(crate) struct PlanarImageSource {
    frame: GeographicFrame,
    /// Absent for Full, which has no finite support or boundary index.
    finite: Option<FiniteSupport>,
    /// Latitude enclosure of all admitted literal records, before selection.
    latitude: Option<(f64, f64)>,
    /// Distinct periodic copies have disjoint longitude projections.
    separated_copies: bool,
}

/// Selected finite carriers and their admitted area index and visible spans.
struct FiniteSupport {
    support: ExactMetricSupport,
    area: Option<ExactLocationIndex<AreaLocationLabels>>,
    /// Actual area interfaces and residual spans, excluding absorbed
    /// internal incidence. IDs still address `support.spans`.
    visible: Vec<usize>,
}

/// One operation's image predicates and interface descriptors.
pub(crate) struct PlanarImageQuery<'a> {
    source: &'a PlanarImageSource,
    area: Option<PeriodicPlanarImageQuery<'a>>,
}

/// Native selected span with its original carrier and exact source window.
///
/// A contact parameter is local to this span. `original_parameter` maps it
/// back to the original literal carrier without a projected inverse.
pub(crate) struct PlanarImageCurve<'a> {
    span: &'a ExactMetricSpan,
    boundary: Option<&'a PeriodicImageBoundary>,
}

/// Enclosure of every possible contact with one native H3 parameter patch.
///
/// Latitude zero or integer longitude phases remain a scalar interval equation;
/// no individual periodic copy becomes a new source.
pub(crate) struct PlanarImageContactRange {
    pub(crate) parameter: [ExactRational; 2],
    equation: ContactEquation,
    /// The entire patch's relevant coordinate window lies inside the source
    /// span, or the horizontal source covers the complete physical parallel.
    pub(crate) source_interior: bool,
}

/// Horizontal curves solve latitude zero; other curves solve integer longitude
/// phases after inversion at the native target latitude.
enum ContactEquation {
    Latitude([ExactRational; 2]),
    Longitude([ExactRational; 2]),
}

impl PlanarImageSource {
    /// Compose complete literal input support before taking any periodic image.
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        crate::geographic::admit_coordinates(frame, shape)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let normalized = normalize_accepted_geographic_latitudes_in_frame(shape, frame);
        let shape = &normalized;
        let bounds = shape.bounds();
        let latitude = bounds.map(|bounds| (bounds.miny(), bounds.maxy()));
        let separated_copies = if let Some(bounds) = bounds {
            ExactRational::from_f64(bounds.maxx())
                .try_subtract(&ExactRational::from_f64(bounds.minx()))?
                .try_cmp(&ExactRational::from_f64(frame.longitude().period()))?
                .is_lt()
        } else {
            false
        };
        let finite = if shape.has_full_polygon() {
            None
        } else {
            let inventory = ExactSourceInventory::from_shapes_xy(&[shape])?;
            let partition = inventory.partition_without_budget()?;
            let mut support = inventory
                .metric_support_with_boundary(&partition, AreaLocationStrategy::PersistentSlabs)?;
            let area = support
                .area_location_cells
                .take()
                .map(ExactLocationIndex::from_cells);
            let mut visible = Vec::with_capacity(support.spans.len());
            for (id, span) in support.spans.iter().enumerate() {
                let boundary = *support
                    .boundary_spans
                    .as_ref()
                    .expect("requested boundary incidence")
                    .get(id)
                    .expect("boundary incidence parallels selected spans");
                if boundary {
                    visible.push(id);
                    continue;
                }
                let internal = if let Some(area) = &area {
                    area.locate_exact(&homogeneous(&interpolate(
                        &span_points(span)?,
                        &ExactRational::from_f64(0.5),
                    )?)?)?
                } else {
                    false
                };
                if !internal {
                    visible.push(id);
                }
            }
            Some(FiniteSupport {
                support,
                area,
                visible,
            })
        };
        Ok(Self {
            frame,
            finite,
            latitude,
            separated_copies,
        })
    }

    pub(crate) fn query(&self) -> Result<PlanarImageQuery<'_>> {
        let area = self
            .finite
            .as_ref()
            .and_then(|finite| finite.area.as_ref())
            .map(|index| index.periodic_image_query(self.frame))
            .transpose()?;
        Ok(PlanarImageQuery { source: self, area })
    }
}

impl PlanarImageQuery<'_> {
    pub(crate) const fn is_full(&self) -> bool {
        self.source.finite.is_none()
    }

    pub(crate) const fn has_area(&self) -> bool {
        self.is_full() || self.area.is_some()
    }

    pub(crate) fn area_location(&self, point: Point) -> Result<Loc> {
        if self.is_full() {
            return Ok(Loc::Interior);
        }
        self.area
            .as_ref()
            .map_or(Ok(Loc::Exterior), |area| area.area_location(point))
    }

    /// Complete closed support, including isolated and collapsed support.
    pub(crate) fn covers(&self, point: Point) -> Result<bool> {
        if self.is_full() {
            return Ok(true);
        }
        if let Some(area) = &self.area
            && area.covers(point)?
        {
            return Ok(true);
        }
        let point = [
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(
                crate::geographic::Latitude::from_admitted(self.source.frame, point.y).get(),
            ),
        ];
        let Some(FiniteSupport {
            support, visible, ..
        }) = &self.source.finite
        else {
            return Ok(true);
        };
        for &id in visible {
            let span = support.spans.get(id).expect("visible native span");
            if let Some(points) =
                latitude_clip(&span_points(span)?, &[point[1].clone(), point[1].clone()])?
                && (self.is_pole(&point[1])?
                    || self.phase_exists(
                        &smaller(&points[0][0], &points[1][0])?.try_subtract(&point[0])?,
                        &larger(&points[0][0], &points[1][0])?.try_subtract(&point[0])?,
                    )?)
            {
                return Ok(true);
            }
        }
        for node in &support.points {
            let source = coordinates(node.homogeneous())?;
            if source[1].try_cmp(&point[1])?.is_eq()
                && (self.is_pole(&point[1])?
                    || self
                        .residual(&source[0].try_subtract(&point[0])?)?
                        .is_zero())
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn covers_bounds(&self, bounds: Bounds) -> Result<bool> {
        if self.is_full() {
            return Ok(true);
        }
        if self
            .source
            .latitude
            .is_none_or(|(south, north)| bounds.miny() < south || bounds.maxy() > north)
        {
            return Ok(false);
        }
        self.area
            .as_ref()
            .map_or(Ok(false), |area| area.covers_bounds(bounds))
    }

    /// Exact selected-support relation to one ordered CRS84 rectangle.
    ///
    /// Whole-area coverage is certified by the periodic slab owner. Otherwise
    /// selected area interfaces, residual curves and isolated points are
    /// checked against the same physical image without rebuilding topology.
    pub(crate) fn classify_bounds(
        &self,
        bounds: Bounds,
    ) -> Result<ExactGeographicRectangleLocation> {
        if self.is_full() || self.covers_bounds(bounds)? {
            return Ok(ExactGeographicRectangleLocation::Interior);
        }
        let center = Point::new_raw_xy(
            f64::midpoint(bounds.minx(), bounds.maxx()),
            f64::midpoint(bounds.miny(), bounds.maxy()),
        );
        let center_location = self.area_location(center)?;
        let mut support_contact = false;
        let mut area_boundary_contact = false;
        let corners = [
            Point::new_raw_xy(bounds.minx(), bounds.miny()),
            Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            Point::new_raw_xy(bounds.maxx(), bounds.maxy()),
            Point::new_raw_xy(bounds.minx(), bounds.maxy()),
            center,
        ];
        for point in corners {
            support_contact |= self.covers(point)?;
            support_contact |= self.area_location(point)? != Loc::Exterior;
        }
        for curve in self.curves() {
            if let Some(contact) = self.contact_range(&curve, [bounds.minx(), bounds.maxx()], [
                bounds.miny(),
                bounds.maxy(),
            ])? && self.contact_has_phase(&contact)?
            {
                support_contact = true;
                area_boundary_contact |= curve.is_areal();
            }
        }
        for point in self.isolated_points() {
            support_contact |= self.position_intersects_bounds(&point?, bounds)?;
        }
        if center_location == Loc::Interior && !area_boundary_contact {
            return Ok(ExactGeographicRectangleLocation::Interior);
        }
        if support_contact {
            return Ok(ExactGeographicRectangleLocation::Boundary);
        }
        Ok(ExactGeographicRectangleLocation::Outside)
    }

    pub(crate) fn position_intersects_bounds(
        &self,
        point: &Position,
        bounds: Bounds,
    ) -> Result<bool> {
        let south = ExactRational::from_f64(bounds.miny());
        let north = ExactRational::from_f64(bounds.maxy());
        if point[1].try_cmp(&south)?.is_lt() || point[1].try_cmp(&north)?.is_gt() {
            return Ok(false);
        }
        if self.is_pole(&point[1])? {
            return Ok(true);
        }
        let west = ExactRational::from_f64(bounds.minx());
        let east = ExactRational::from_f64(bounds.maxx());
        self.phase_exists(
            &point[0].try_subtract(&east)?,
            &point[0].try_subtract(&west)?,
        )
    }

    /// Exclude a selected curve only when its complete periodic image misses
    /// the supplied physical rectangle.
    pub(crate) fn curve_may_intersect_bounds(
        &self,
        curve: &PlanarImageCurve<'_>,
        bounds: Bounds,
    ) -> Result<bool> {
        for endpoint in curve.points()? {
            if self.position_intersects_bounds(&endpoint, bounds)? {
                return Ok(true);
            }
        }
        let Some(contact) = self.contact_range(curve, [bounds.minx(), bounds.maxx()], [
            bounds.miny(),
            bounds.maxy(),
        ])?
        else {
            return Ok(false);
        };
        self.contact_has_phase(&contact)
    }

    pub(crate) fn may_intersect_bounds(&self, bounds: Bounds) -> Result<bool> {
        if self.is_full() {
            return Ok(true);
        }
        if self
            .source
            .latitude
            .is_none_or(|(south, north)| bounds.maxy() < south || bounds.miny() > north)
        {
            return Ok(false);
        }
        if let Some(area) = &self.area
            && area.may_intersect_bounds(bounds)?
        {
            return Ok(true);
        }
        let y = [
            ExactRational::from_f64(bounds.miny()),
            ExactRational::from_f64(bounds.maxy()),
        ];
        let x = [
            ExactRational::from_f64(bounds.minx()),
            ExactRational::from_f64(bounds.maxx()),
        ];
        let Some(FiniteSupport {
            support, visible, ..
        }) = &self.source.finite
        else {
            return Ok(true);
        };
        for &id in visible {
            if let Some(points) = latitude_clip(
                &span_points(support.spans.get(id).expect("visible span"))?,
                &y,
            )? && (self.is_pole(&points[0][1])?
                || self.is_pole(&points[1][1])?
                || self.phase_exists(
                    &smaller(&points[0][0], &points[1][0])?.try_subtract(&x[1])?,
                    &larger(&points[0][0], &points[1][0])?.try_subtract(&x[0])?,
                )?)
            {
                return Ok(true);
            }
        }
        for node in &support.points {
            let point = coordinates(node.homogeneous())?;
            if !point[1].try_cmp(&y[0])?.is_lt()
                && !point[1].try_cmp(&y[1])?.is_gt()
                && (self.is_pole(&point[1])?
                    || self.phase_exists(
                        &point[0].try_subtract(&x[1])?,
                        &point[0].try_subtract(&x[0])?,
                    )?)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn curves(&self) -> impl Iterator<Item = PlanarImageCurve<'_>> + '_ {
        let (spans, visible): (&[ExactMetricSpan], &[usize]) =
            self.source.finite.as_ref().map_or((&[], &[]), |finite| {
                (finite.support.spans.as_slice(), finite.visible.as_slice())
            });
        visible.iter().map(move |&id| {
            let span = spans.get(id).expect("selected native span");
            let boundary = self.area.as_ref().and_then(|area| {
                let boundaries = area.boundaries();
                boundaries
                    .binary_search_by_key(&span.native_span, |edge| edge.span)
                    .ok()
                    .and_then(|id| boundaries.get(id))
            });
            PlanarImageCurve { span, boundary }
        })
    }

    pub(crate) fn isolated_points(&self) -> impl Iterator<Item = Result<Position>> + '_ {
        let points = self
            .source
            .finite
            .as_ref()
            .map_or(&[][..], |finite| finite.support.points.as_slice());
        points.iter().map(|point| coordinates(point.homogeneous()))
    }

    pub(crate) fn activity(
        &self,
        curve: &PlanarImageCurve<'_>,
        parameter: &[ExactRational; 2],
    ) -> Result<PlanarImageActivity> {
        match (&self.area, curve.boundary) {
            (Some(area), Some(boundary)) => {
                if self.source.separated_copies {
                    let points = curve.points()?;
                    if !self.is_pole(&points[0][1])? && !self.is_pole(&points[1][1])? {
                        // The selected Cartesian interface has one occupied and
                        // one unoccupied side. Disjoint periodic projections
                        // cannot fill that outside side away from the poles.
                        return Ok(PlanarImageActivity::AllActive);
                    }
                }
                area.activity(boundary, parameter)
            },
            _ => Ok(PlanarImageActivity::AllActive),
        }
    }

    /// Native source-parameter bracket over a physical contact window.
    ///
    /// This uses the exact affine source equation and the native target's
    /// outward longitude/latitude window. It never enumerates longitude copies.
    pub(crate) fn contact_range(
        &self,
        curve: &PlanarImageCurve<'_>,
        longitude: [f64; 2],
        latitude: [f64; 2],
    ) -> Result<Option<PlanarImageContactRange>> {
        let [a, b] = curve.points()?;
        let dy = b[1].try_subtract(&a[1])?;
        if dy.is_zero() {
            let difference = [
                a[1].try_subtract(&ExactRational::from_f64(latitude[1]))?,
                a[1].try_subtract(&ExactRational::from_f64(latitude[0]))?,
            ];
            let dx = b[0].try_subtract(&a[0])?;
            if dx.is_zero() {
                return Ok(None);
            }
            let domain = curve.contact_domain(self.source.frame.longitude().period())?;
            let x = [
                curve.at(&domain[0])?[0].clone(),
                curve.at(&domain[1])?[0].clone(),
            ];
            let source_low = smaller(&x[0], &x[1])?;
            let source_high = larger(&x[0], &x[1])?;
            let target_low = ExactRational::from_f64(longitude[0]);
            let target_high = ExactRational::from_f64(longitude[1]);
            let low = source_low.try_subtract(&target_high)?;
            let high = source_high.try_subtract(&target_low)?;
            let period = ExactRational::from_f64(self.source.frame.longitude().period());
            let nearest = low.try_subtract(&self.residual(&low)?)?;
            let first = if nearest.try_cmp(&low)?.is_lt() {
                nearest.try_add(&period)?
            } else {
                nearest
            };
            if first.try_cmp(&high)?.is_gt() {
                return Ok(None);
            }
            let nearest = high.try_subtract(&self.residual(&high)?)?;
            let last = if nearest.try_cmp(&high)?.is_gt() {
                nearest.try_subtract(&period)?
            } else {
                nearest
            };
            let t = [
                target_low
                    .try_add(&first)?
                    .try_subtract(&a[0])?
                    .try_quotient(&dx)?,
                target_high
                    .try_add(&last)?
                    .try_subtract(&a[0])?
                    .try_quotient(&dx)?,
            ];
            let parameter = [
                larger(&smaller(&t[0], &t[1])?, &domain[0])?,
                smaller(&larger(&t[0], &t[1])?, &domain[1])?,
            ];
            let full_parallel = larger(&a[0], &b[0])?
                .try_subtract(&smaller(&a[0], &b[0])?)?
                .try_cmp(&period)?
                .is_ge();
            let mut source_interior = full_parallel;
            for phase in [&first, &last] {
                source_interior |= target_low.try_add(phase)?.try_cmp(&source_low)?.is_gt()
                    && target_high.try_add(phase)?.try_cmp(&source_high)?.is_lt();
            }
            return Ok(Some(PlanarImageContactRange {
                parameter,
                equation: ContactEquation::Latitude(difference),
                source_interior,
            }));
        }
        let t = [
            ExactRational::from_f64(latitude[0])
                .try_subtract(&a[1])?
                .try_quotient(&dy)?,
            ExactRational::from_f64(latitude[1])
                .try_subtract(&a[1])?
                .try_quotient(&dy)?,
        ];
        let low = smaller(&t[0], &t[1])?;
        let high = larger(&t[0], &t[1])?;
        let source_interior = low.try_cmp(&ExactRational::zero())?.is_gt()
            && high.try_cmp(&ExactRational::one())?.is_lt();
        let parameter = [
            larger(&low, &ExactRational::zero())?,
            smaller(&high, &ExactRational::one())?,
        ];
        if parameter[0].try_cmp(&parameter[1])?.is_gt() {
            return Ok(None);
        }
        let x = [
            curve.at(&parameter[0])?[0].clone(),
            curve.at(&parameter[1])?[0].clone(),
        ];
        let difference = [
            smaller(&x[0], &x[1])?.try_subtract(&ExactRational::from_f64(longitude[1]))?,
            larger(&x[0], &x[1])?.try_subtract(&ExactRational::from_f64(longitude[0]))?,
        ];
        Ok(Some(PlanarImageContactRange {
            parameter,
            equation: ContactEquation::Longitude(difference),
            source_interior,
        }))
    }

    pub(crate) fn contact_has_phase(&self, range: &PlanarImageContactRange) -> Result<bool> {
        match &range.equation {
            ContactEquation::Longitude(difference) => {
                self.phase_exists(&difference[0], &difference[1])
            },
            ContactEquation::Latitude(difference) => {
                Ok(!difference[0].try_cmp(&ExactRational::zero())?.is_gt()
                    && !difference[1].try_cmp(&ExactRational::zero())?.is_lt())
            },
        }
    }

    /// A strict intermediate phase establishes a continuous crossing. Endpoints
    /// remain enclosed, so a wrapped branch cannot manufacture a sign change.
    pub(crate) fn crosses_phase(
        &self,
        a: &PlanarImageContactRange,
        b: &PlanarImageContactRange,
    ) -> Result<bool> {
        if !a.source_interior || !b.source_interior {
            return Ok(false);
        }
        let (a, b) = match (&a.equation, &b.equation) {
            (ContactEquation::Longitude(a), ContactEquation::Longitude(b)) => (a, b),
            (ContactEquation::Latitude(a), ContactEquation::Latitude(b)) => {
                return Ok(a[1].try_cmp(&ExactRational::zero())?.is_lt()
                    && b[0].try_cmp(&ExactRational::zero())?.is_gt()
                    || b[1].try_cmp(&ExactRational::zero())?.is_lt()
                        && a[0].try_cmp(&ExactRational::zero())?.is_gt());
            },
            (ContactEquation::Longitude(_), ContactEquation::Latitude(_))
            | (ContactEquation::Latitude(_), ContactEquation::Longitude(_)) => {
                unreachable!(
                    "one source curve keeps its contact equation across native target patches"
                )
            },
        };
        for (low, high) in [(&a[1], &b[0]), (&b[1], &a[0])] {
            if !low.try_cmp(high)?.is_lt() {
                continue;
            }
            let nearest = low.try_subtract(&self.residual(low)?)?;
            let first = if nearest.try_cmp(low)?.is_gt() {
                nearest
            } else {
                nearest.try_add(&ExactRational::from_f64(
                    self.source.frame.longitude().period(),
                ))?
            };
            if first.try_cmp(high)?.is_lt() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// One exact translation chosen near a physical longitude anchor.
    pub(crate) fn phase_near(
        &self,
        curve: &PlanarImageCurve<'_>,
        t: &ExactRational,
        longitude: f64,
    ) -> Result<ExactRational> {
        let difference = curve.at(t)?[0].try_subtract(&ExactRational::from_f64(longitude))?;
        difference.try_subtract(&self.residual(&difference)?)
    }

    /// One physical longitude spelling for an exact selected source point.
    pub(crate) fn physical_point(&self, point: &Position) -> Result<Position> {
        Ok([self.residual(&point[0])?, point[1].clone()])
    }

    fn is_pole(&self, y: &ExactRational) -> Result<bool> {
        let pole = self.source.frame.pole().abs();
        Ok(y.try_cmp(&ExactRational::from_f64(pole))?.is_eq()
            || y.try_cmp(&ExactRational::from_f64(-pole))?.is_eq())
    }

    fn residual(&self, value: &ExactRational) -> Result<ExactRational> {
        split_rational_native_site_with_work(
            value,
            self.source.frame.longitude().period(),
            self.source.frame.longitude().half_period(),
            &mut Unmetered,
        )
        .map(|(residual, _)| residual.into_owned())
    }

    fn phase_exists(&self, low: &ExactRational, high: &ExactRational) -> Result<bool> {
        let nearest = low.try_subtract(&self.residual(low)?)?;
        let first = if nearest.try_cmp(low)?.is_lt() {
            nearest.try_add(&ExactRational::from_f64(
                self.source.frame.longitude().period(),
            ))?
        } else {
            nearest
        };
        Ok(!first.try_cmp(high)?.is_gt())
    }
}

impl PlanarImageCurve<'_> {
    pub(crate) const fn is_areal(&self) -> bool {
        self.boundary.is_some()
    }

    pub(crate) const fn native_span(&self) -> u32 {
        self.span.native_span
    }

    pub(crate) fn points(&self) -> Result<[Position; 2]> {
        span_points(self.span)
    }

    pub(crate) fn at(&self, t: &ExactRational) -> Result<Position> {
        interpolate(&self.points()?, t)
    }

    /// Horizontal full laps share one complete physical parallel. Choose one
    /// retained original-parameter window instead of expanding its turns.
    pub(crate) fn contact_domain(&self, period: f64) -> Result<[ExactRational; 2]> {
        let [a, b] = self.points()?;
        if a[1].try_cmp(&b[1])?.is_eq() {
            let dx = larger(&a[0], &b[0])?.try_subtract(&smaller(&a[0], &b[0])?)?;
            let period = ExactRational::from_f64(period);
            if dx.try_cmp(&period)?.is_gt() {
                return Ok([ExactRational::zero(), period.try_quotient(&dx)?]);
            }
        }
        Ok([ExactRational::zero(), ExactRational::one()])
    }
    pub(crate) fn original_parameter(&self, local: &ExactRational) -> Result<ExactRational> {
        let [sn, sd] = &self.span.start_parameter;
        let [en, ed] = &self.span.end_parameter;
        let start = ExactRational::new(sn.clone(), sd.clone())?;
        let end = ExactRational::new(en.clone(), ed.clone())?;
        start.try_add(&end.try_subtract(&start)?.try_product(local)?)
    }
}

fn span_points(span: &ExactMetricSpan) -> Result<[Position; 2]> {
    Ok([
        coordinates(span.start.homogeneous())?,
        coordinates(span.end.homogeneous())?,
    ])
}

fn coordinates([x, y, w]: &[ExactDyadic; 3]) -> Result<Position> {
    Ok([
        ExactRational::new(x.clone(), w.clone())?,
        ExactRational::new(y.clone(), w.clone())?,
    ])
}

fn homogeneous([x, y]: &Position) -> Result<[ExactDyadic; 3]> {
    let (xn, xd) = x.components();
    let (yn, yd) = y.components();
    Ok([
        xn.try_product(yd)?,
        yn.try_product(xd)?,
        xd.try_product(yd)?,
    ])
}

fn interpolate([a, b]: &[Position; 2], t: &ExactRational) -> Result<Position> {
    Ok([
        a[0].try_add(&b[0].try_subtract(&a[0])?.try_product(t)?)?,
        a[1].try_add(&b[1].try_subtract(&a[1])?.try_product(t)?)?,
    ])
}

fn latitude_clip(
    points: &[Position; 2],
    window: &[ExactRational; 2],
) -> Result<Option<[Position; 2]>> {
    let [a, b] = points;
    if a[1].try_cmp(&b[1])?.is_eq() {
        return Ok(
            if a[1].try_cmp(&window[0])?.is_lt() || a[1].try_cmp(&window[1])?.is_gt() {
                None
            } else {
                Some(points.clone())
            },
        );
    }
    let delta = b[1].try_subtract(&a[1])?;
    let t = [
        window[0].try_subtract(&a[1])?.try_quotient(&delta)?,
        window[1].try_subtract(&a[1])?.try_quotient(&delta)?,
    ];
    let low = larger(&smaller(&t[0], &t[1])?, &ExactRational::zero())?;
    let high = smaller(&larger(&t[0], &t[1])?, &ExactRational::one())?;
    Ok(if low.try_cmp(&high)?.is_gt() {
        None
    } else {
        Some([interpolate(points, &low)?, interpolate(points, &high)?])
    })
}

fn smaller(a: &ExactRational, b: &ExactRational) -> Result<ExactRational> {
    Ok(if a.try_cmp(b)?.is_gt() {
        b.clone()
    } else {
        a.clone()
    })
}

fn larger(a: &ExactRational, b: &ExactRational) -> Result<ExactRational> {
    Ok(if a.try_cmp(b)?.is_lt() {
        b.clone()
    } else {
        a.clone()
    })
}

#[cfg(test)]
mod tests;
