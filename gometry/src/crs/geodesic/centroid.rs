//! Physical first moments of original geographic members.
//!
//! This owner integrates retained curves and source-region boundaries on the
//! selected measuring spheroid. The occurrence traversal preserves logical
//! member mass, including compressed collection DAGs. Only the highest
//! nonzero-dimensional mass contributes to the final radial projection.
//! Surface radius cancels within that stratum; moments therefore use a unit
//! equatorial axis, retaining numerical angular scales through the reduction.

use super::GeodesicMetric;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    CoordSeq, CoordinateAxes, Coordinates as _, ExactDyadic, GeometryErrorKind, GeometryKind,
    Point, Polygon, RingWinding, Shape, TopologyDomain, closed_columns_winding, round_ratio,
};
use crate::work::Unmetered;

mod path;

/// Component order of the Cartesian first moment, each integrated separately.
#[derive(Clone, Copy)]
enum MomentComponent {
    X,
    Y,
    Z,
}

impl MomentComponent {
    const ORDER: [Self; 3] = [Self::X, Self::Y, Self::Z];

    const fn select(self, [x, y, z]: [f64; 3]) -> f64 {
        match self {
            Self::X => x,
            Self::Y => y,
            Self::Z => z,
        }
    }
}

/// Physical centroid on the selected surface, published in the original frame.
///
/// Z/M are not mass coordinates. Full and cancelling moments remain nonempty;
/// an unavailable numerical direction uses the conventional native `(0, 0)`.
pub(crate) fn physical_centroid(
    metric: &GeodesicMetric,
    shape: &Shape,
    domain: TopologyDomain,
) -> Result<Shape> {
    super::ensure_geographic_domain_in_frame(metric.frame, shape)?;
    if let Shape::Point(point) = shape {
        return metric
            .frame
            .canonical_computed_point(point.to_xy())
            .map(Shape::Point)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()).into());
    }
    let surface = Surface { metric, domain };
    let mut total = Moments::empty();
    crate::geometry::for_each_weighted_leaf(shape, |leaf, occurrences| {
        let contribution = surface.leaf(leaf)?;
        total.merge(contribution, occurrences)
    })?;
    if total.dimension.is_none() {
        return Ok(Shape::Empty(GeometryKind::Point, CoordinateAxes::XY));
    }
    let scale = total
        .vector
        .iter()
        .max_by(|left, right| left.cmp_magnitude(right))
        .expect("a spatial moment has three components")
        .clone()
        .abs();
    if scale.is_zero() {
        return Ok(Shape::Point(Point::new_raw_xy(0.0, 0.0)));
    }
    let [x, y, z] = [
        round_ratio(&total.vector[0], &scale)?,
        round_ratio(&total.vector[1], &scale)?,
        round_ratio(&total.vector[2], &scale)?,
    ];
    let latitude = radial_latitude([x, y, z], 1.0 - metric.geodesic.f)?;
    let longitude = y.atan2(x);
    let point = metric
        .frame
        .point_from_geodesic(Point::new_raw_xy(
            longitude.to_degrees(),
            latitude.to_degrees(),
        ))
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
    Ok(Shape::Point(point))
}

/// A higher dimension replaces all accumulated lower-dimensional moments.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum MassDimension {
    Point,
    Line,
    Area,
}

struct Moments {
    dimension: Option<MassDimension>,
    vector: [ExactDyadic; 3],
}

impl Moments {
    const fn empty() -> Self {
        Self {
            dimension: None,
            vector: [
                ExactDyadic::zero(),
                ExactDyadic::zero(),
                ExactDyadic::zero(),
            ],
        }
    }

    fn at(dimension: MassDimension) -> Self {
        Self {
            dimension: Some(dimension),
            ..Self::empty()
        }
    }

    fn merge(&mut self, other: Self, occurrences: &ExactDyadic) -> Result<()> {
        if other.dimension < self.dimension || other.dimension.is_none() {
            return Ok(());
        }
        if other.dimension > self.dimension {
            *self = Self::at(other.dimension.expect("nonempty mass has a dimension"));
        }
        for (total, value) in self.vector.iter_mut().zip(other.vector) {
            *total = ExactDyadic::try_add_refs(total, &value.try_product(occurrences)?)?;
        }
        Ok(())
    }

    fn add_scaled(&mut self, values: [f64; 3], scale: &ExactDyadic) -> Result<()> {
        for (total, value) in self.vector.iter_mut().zip(values) {
            if !value.is_finite() {
                return Err(numerical_failure());
            }
            *total = ExactDyadic::try_add_refs(
                total,
                &ExactDyadic::from_f64(value).try_product(scale)?,
            )?;
        }
        Ok(())
    }
}

struct Surface<'a> {
    metric: &'a GeodesicMetric,
    domain: TopologyDomain,
}

impl Surface<'_> {
    fn leaf(&self, shape: &Shape) -> Result<Moments> {
        match shape {
            Shape::Point(point) => self.point(*point),
            Shape::MultiPoint(points) => {
                let mut total = Moments::empty();
                for point in points {
                    total.merge(self.point(point)?, &ExactDyadic::one())?;
                }
                Ok(total)
            },
            Shape::LineString(line) => self.line(line.as_coords()),
            Shape::MultiLineString(lines) => {
                let mut total = Moments::empty();
                for line in lines {
                    total.merge(self.line(line.as_coords())?, &ExactDyadic::one())?;
                }
                Ok(total)
            },
            Shape::Polygon(polygon) => self.polygon(polygon),
            Shape::MultiPolygon(polygons) => {
                let mut total = Moments::empty();
                for polygon in polygons {
                    total.merge(self.polygon(polygon)?, &ExactDyadic::one())?;
                }
                Ok(total)
            },
            Shape::Empty(..) => Ok(Moments::empty()),
            Shape::GeometryCollection(_) => unreachable!("weighted traversal supplies leaves"),
            crate::geometry::Shape::Extended(extended) => {
                Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ))
            },
        }
    }

    fn point(&self, point: Point) -> Result<Moments> {
        let (longitude, latitude) = geodetic(self.metric.frame, point);
        let (sl, cl) = super::sincos_degrees(longitude, 0.0);
        let (sp, cp) = super::sincos_degrees(latitude, 0.0);
        let mut moments = Moments::at(MassDimension::Point);
        moments.add_scaled(self.position([cp * cl, cp * sl, sp]), &ExactDyadic::one())?;
        Ok(moments)
    }

    fn line(&self, coordinates: &CoordSeq) -> Result<Moments> {
        let mut moments = Moments::empty();
        for [start, end] in coordinates.segment_pairs() {
            let records = [start, end];
            if let Some(parallel) = path::parallel(self.metric.frame, self.domain, &records)? {
                if parallel.latitude[1] > 0.0 && !parallel.travel.is_zero() {
                    moments.merge(self.parallel_line(&parallel)?, &ExactDyadic::one())?;
                } else if matches!(self.domain, TopologyDomain::Cartesian)
                    && !parallel.travel.is_zero()
                {
                    // Literal source positions remain distinct at a physical
                    // pole. Zero measured travel does not erase that curve.
                    moments.merge(Moments::at(MassDimension::Line), &ExactDyadic::one())?;
                }
                continue;
            }
            let Some(path) = path::Path::new(self.metric.frame, self.domain, &records, start)?
            else {
                continue;
            };
            // The curve owner established nonconstant model geometry. Its
            // measured length is not a second dimension-admission test.
            let mut edge = Moments::at(MassDimension::Line);
            let mut vector = [0.0; 3];
            let scale = [0.0, 0.5, 1.0]
                .into_iter()
                .map(|parameter| {
                    let sample = path.sample(parameter);
                    let position = self.position(sample.normal);
                    self.speed(&sample).abs()
                        * position.into_iter().map(f64::abs).fold(0.0, f64::max)
                })
                .fold(0.0, f64::max);
            for (component, value) in MomentComponent::ORDER.into_iter().zip(&mut vector) {
                *value = super::path_integral::integrate_with_roundoff_scale(
                    0.0,
                    1.0,
                    |parameter| {
                        let sample = path.sample(parameter);
                        component.select(self.position(sample.normal)) * self.speed(&sample)
                    },
                    scale,
                    &mut Unmetered,
                )?;
            }
            edge.add_scaled(vector, &path.scale)?;
            moments.merge(edge, &ExactDyadic::one())?;
        }
        if moments.dimension.is_none() {
            for point in coordinates {
                moments.merge(self.point(point)?, &ExactDyadic::one())?;
            }
        }
        Ok(moments)
    }

    /// Integrate a parallel without enumerating or sampling longitude turns.
    fn parallel_line(&self, parallel: &path::Parallel) -> Result<Moments> {
        let [sp, cp] = parallel.latitude;
        let b = 1.0 - self.metric.geodesic.f;
        let denominator = cp.hypot(b * sp);
        let radius = cp / denominator;
        let sign = match parallel.travel.sign() {
            ExactSign::Negative => -1.0,
            ExactSign::Zero | ExactSign::Positive => 1.0,
        };
        let [cosine, sine] = parallel.longitude_mean;
        let mut moments = Moments::at(MassDimension::Line);
        moments.add_scaled(
            [
                sign * radius * radius * cosine,
                sign * radius * radius * sine,
                0.0,
            ],
            &parallel.residual,
        )?;
        moments.add_scaled(
            [0.0, 0.0, radius * b * ((b * sp) / denominator)],
            &parallel.travel.clone().abs(),
        )?;
        Ok(moments)
    }

    fn polygon(&self, polygon: &Polygon) -> Result<Moments> {
        if polygon.is_full() {
            return Ok(Moments::at(MassDimension::Area));
        }
        match self.polygon_dimension(polygon)? {
            Some(MassDimension::Area) => {},
            Some(MassDimension::Line | MassDimension::Point) => {
                return self.polygon_boundary(polygon);
            },
            None => return Ok(Moments::empty()),
        }
        let mut moments = Moments::at(MassDimension::Area);
        for (index, ring) in polygon.rings().enumerate() {
            let sign = if matches!(self.domain, TopologyDomain::Cartesian) {
                let coordinates = ring.coords();
                let orientation = match closed_columns_winding(
                    coordinates.xs(),
                    coordinates.ys(),
                    coordinates.len().wrapping_sub(1),
                ) {
                    RingWinding::Degenerate => continue,
                    RingWinding::CounterClockwise => 1.0,
                    RingWinding::Clockwise => -1.0,
                };
                orientation
                    * if index == 0 { 1.0 } else { -1.0 }
                    * self.metric.frame.longitude_orientation_sign()
                    * self.metric.frame.latitude_orientation_sign()
            } else {
                match polygon.ring_interior(index).ok_or_else(|| {
                    GeometryErrorKind::message("physical centroid requires admitted region sides")
                })? {
                    SurfaceSide::Left => 1.0,
                    SurfaceSide::Right => -1.0,
                }
            };
            let anchor = ring.nth_coord(0);
            let (longitude, latitude) = geodetic(self.metric.frame, anchor);
            let (sl, cl) = super::sincos_degrees(longitude, 0.0);
            let (_, cp) = super::sincos_degrees(latitude, 0.0);
            let anchor_normal @ [anchor_x, anchor_y] = [cp * cl, cp * sl];
            let mut boundary = Moments::at(MassDimension::Area);
            for records in ring.segment_pairs() {
                let [start, end] = records;
                if matches!(self.domain, TopologyDomain::Cartesian)
                    && path::unresolved_phase(
                        (end.x - start.x) * self.metric.frame.longitude().radians_per_unit(),
                    )
                    && let Some(parallel) =
                        path::parallel(self.metric.frame, self.domain, &records)?
                {
                    let [sp, cp] = parallel.latitude;
                    let [_, potential, _] = self.boundary_coefficients([cp, 0.0, sp]);
                    boundary.add_scaled([0.0, 0.0, potential * cp * cp], &parallel.travel)?;
                    let [cosine, sine] = parallel.longitude_mean;
                    boundary.add_scaled(
                        [
                            0.0,
                            0.0,
                            -potential * cp * (anchor_x * cosine + anchor_y * sine),
                        ],
                        &parallel.residual,
                    )?;
                    continue;
                }
                let Some(path) = path::Path::new(self.metric.frame, self.domain, &records, anchor)?
                else {
                    continue;
                };
                let mut vector = [0.0; 3];
                let scale = [0.0, 0.5, 1.0]
                    .into_iter()
                    .map(|parameter| self.boundary_scale(&path.sample(parameter), anchor_normal))
                    .fold(0.0, f64::max);
                for (component, value) in MomentComponent::ORDER.into_iter().zip(&mut vector) {
                    *value = super::path_integral::integrate_with_roundoff_scale(
                        0.0,
                        1.0,
                        |parameter| {
                            component.select(self.boundary(&path.sample(parameter), anchor_normal))
                        },
                        scale,
                        &mut Unmetered,
                    )?;
                }
                boundary.add_scaled(vector, &path.scale)?;
            }
            moments.merge(boundary, &ExactDyadic::from_f64(sign))?;
        }
        Ok(moments)
    }

    /// Ordinary Cartesian chart admission and nonzero source winding establish
    /// area without a graph. Native spherical rings use their original wide
    /// integral as a sufficient areal-winding fact. Every inconclusive case and
    /// hole composition defers to the existing model-owned relation.
    fn polygon_dimension(&self, polygon: &Polygon) -> Result<Option<MassDimension>> {
        let shape = Shape::Polygon(polygon.clone());
        let prepared = crate::geometry::PreparedPlan::transient(&shape);
        let no_holes = polygon.rings().len() == 1;
        let relation = match self.domain {
            TopologyDomain::Cartesian => {
                if no_holes
                    && !crate::geometry::ring_winding(
                        polygon
                            .shell()
                            .expect("Full was handled before dimension admission"),
                    )
                    .is_degenerate()
                {
                    return Ok(Some(MassDimension::Area));
                }
                crate::geometry::graph_relate_data(&prepared, &prepared)?
            },
            TopologyDomain::Chart(frame) => {
                // This certifies only the original boundary's chart and rank,
                // not which side is selected or where that region is bounded.
                // Either retained side of a nonzero boundary has area.
                if no_holes
                    && prepared
                        .bounds()
                        .is_some_and(|bounds| frame.bounds_certify_ordinary_support(bounds))
                    && !crate::geometry::ring_winding(
                        polygon
                            .shell()
                            .expect("Full was handled before dimension admission"),
                    )
                    .is_degenerate()
                {
                    return Ok(Some(MassDimension::Area));
                }
                let cache = crate::geometry::FrameDependentCaches::default();
                let geographic =
                    crate::geometry::GeographicPrepared::try_new(&prepared, &cache, frame)?;
                crate::geometry::graph_relate_data_geographic(geographic, geographic)?
            },
            TopologyDomain::Spherical(frame) => {
                if no_holes
                    && !crate::geometry::normal_polygon_area(
                        self.metric,
                        polygon,
                        frame,
                        &mut Unmetered,
                    )?
                    .is_zero()
                {
                    return Ok(Some(MassDimension::Area));
                }
                crate::geometry::spherical_relate(&shape, &shape, frame)?
            },
        };
        Ok(relation
            .left_support_dimension()
            .map(|dimension| match dimension {
                crate::geometry::Dimension::Point => MassDimension::Point,
                crate::geometry::Dimension::Curve => MassDimension::Line,
                crate::geometry::Dimension::Surface => MassDimension::Area,
            }))
    }

    /// A model-classified lower-dimensional polygon contributes retained
    /// curves or source point occurrences.
    fn polygon_boundary(&self, polygon: &Polygon) -> Result<Moments> {
        let mut moments = Moments::empty();
        for ring in polygon.rings() {
            moments.merge(self.line(ring.coords())?, &ExactDyadic::one())?;
        }
        Ok(moments)
    }

    /// Squared normalizing denominator on the unit-equatorial-axis spheroid.
    fn denominator_squared([x, y, z]: [f64; 3], polar_ratio: f64) -> f64 {
        let scaled_z = polar_ratio * z;
        x * x + y * y + scaled_z * scaled_z
    }

    /// ECEF position divided by the equatorial axis, at geodetic normal `n`.
    fn position(&self, [x, y, z]: [f64; 3]) -> [f64; 3] {
        let b = 1.0 - self.metric.geodesic.f;
        let denominator = Self::denominator_squared([x, y, z], b).sqrt();
        [
            x / denominator,
            y / denominator,
            b * ((b * z) / denominator),
        ]
    }

    /// Surface speed divided by the equatorial axis and factored angular rate.
    fn speed(&self, sample: &path::Sample) -> f64 {
        let [x, y, z] = sample.normal;
        let [dx, dy, dz] = sample.tangent;
        let b = 1.0 - self.metric.geodesic.f;
        let denominator = Self::denominator_squared([x, y, z], b).sqrt();
        let north_ratio = b / denominator;
        let east = x * dy - y * dx;
        let horizontal = x.hypot(y);
        if horizontal > 0.0 {
            let north_ratio_squared = north_ratio * north_ratio;
            let north = north_ratio_squared * (dz / horizontal) / denominator;
            north.hypot(east / (horizontal * denominator))
        } else {
            // At a pole the normal tangent is horizontal and the two radii agree.
            dx.hypot(dy) / b
        }
    }

    /// Pole-regular first-moment boundary forms on a unit-axis spheroid.
    ///
    /// With `D = 1 + (b²-1)z²` in normal coordinates, the unanchored forms
    /// are `C*y*dz`, `-C*x*dz`, and `B*(x*dy-y*dx)`, where
    /// `C=b²/D^(5/2)` and `B=b/(3D)*(v+1/(1+v))`, `v=b/sqrt(D)`.
    /// Their exterior derivatives are ECEF position times surface area.
    /// Subtracting exact differentials makes every term proportional to the
    /// ring's displacement, preserving small regions without changing its
    /// integral. The whole closed surface has zero moment, so complement
    /// selection needs only the retained boundary orientation.
    fn boundary(&self, sample: &path::Sample, [x0, y0]: [f64; 2]) -> [f64; 3] {
        let [dx, dy, dz] = sample.tangent;
        let [ox, oy, _] = sample.offset;
        let [c, potential, derivative] = self.boundary_coefficients(sample.normal);
        [
            c * oy * dz,
            -c * ox * dz,
            potential * (ox * dy - oy * dx) - derivative * (x0 * oy - y0 * ox) * dz,
        ]
    }

    /// Magnitude of the uncancelled terms in the three boundary forms.
    fn boundary_scale(&self, sample: &path::Sample, [x0, y0]: [f64; 2]) -> f64 {
        let [dx, dy, dz] = sample.tangent;
        let [ox, oy, _] = sample.offset;
        let [c, potential, derivative] = self.boundary_coefficients(sample.normal);
        let x = (c * oy * dz).abs();
        let y = (c * ox * dz).abs();
        let z = potential.abs() * ((ox * dy).abs() + (oy * dx).abs())
            + derivative.abs() * ((x0 * oy).abs() + (y0 * ox).abs()) * dz.abs();
        x.max(y).max(z)
    }

    /// Global boundary potential coefficients and the z derivative of `B`.
    fn boundary_coefficients(&self, [x, y, z]: [f64; 3]) -> [f64; 3] {
        let b = 1.0 - self.metric.geodesic.f;
        let d = Self::denominator_squared([x, y, z], b);
        let v = b / d.sqrt();
        let f = v + (1.0 + v).recip();
        let c = (b / d) * (b / d) / d.sqrt();
        let potential = b * f / (3.0 * d);
        let derivative =
            -(b / d) * ((b * b - 1.0) * z / d) * (2.0 * f + v * (1.0 - (1.0 + v).recip().powi(2)))
                / 3.0;
        [c, potential, derivative]
    }
}

fn numerical_failure() -> crate::error::Error {
    GeometryErrorKind::message(
        "physical centroid could not resolve the selected surface moment at this numerical scale",
    )
}

fn geodetic(frame: GeographicFrame, point: Point) -> (f64, f64) {
    frame
        .to_geodesic_xy(point.x, point.y)
        .expect("physical moment coordinates were admitted in their source frame")
}

/// Scale both arguments before geodetic radial projection, including for
/// spheroids whose squared axis ratio exceeds the binary64 range.
fn radial_latitude([x, y, z]: [f64; 3], polar_axis: f64) -> Result<f64> {
    let horizontal = ExactDyadic::from_f64(x.hypot(y))
        .try_product(&ExactDyadic::from_f64(polar_axis))?
        .try_product(&ExactDyadic::from_f64(polar_axis))?;
    let vertical = ExactDyadic::from_f64(z);
    let scale = if horizontal.cmp_magnitude(&vertical).is_ge() {
        &horizontal
    } else {
        &vertical
    };
    Ok(round_ratio(&vertical, scale)?.atan2(round_ratio(&horizontal, scale)?))
}
