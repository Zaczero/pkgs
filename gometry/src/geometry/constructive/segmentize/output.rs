use std::ops::Range;
use std::sync::{Arc, OnceLock};

use super::plan::{Plan, Route};
use super::{
    CoordSeq, ExpansionBudget, GeographicFrame, Point, Result, ensure_coordseq_vertex_capacity,
    interpolate_subdivision_ordinate, line_segments,
};

/// A distinct original CRS ellipsoid, shared by detached subdivision workers.
/// Resolve it only when a route emits an attributed geographic source sample.
pub(crate) struct SegmentSourceEllipsoid {
    measuring: crate::crs::GeodesicMetric,
    original: OnceLock<crate::crs::GeodesicMetric>,
}

impl SegmentSourceEllipsoid {
    pub(super) fn get(&self) -> Result<&geographiclib_rs::Geodesic> {
        let original = self.original.get_or_try_init(|| {
            self.measuring
                .source_ordinate_metric()
                .map(|metric| metric.expect("explicit sphere has a distinct CRS field ellipsoid"))
        })?;
        Ok(&original.geodesic)
    }
}

/// How interior vertices are placed along a segment.
///
/// Z and M follow the original source edge even when an explicit route places
/// the new XY away from that edge.
#[derive(Clone, Copy)]
pub(crate) enum SegmentPlacement<'a> {
    /// Straight line in coordinate space (projected or CRS-free input).
    Planar,
    /// Straight line measured in output units when native limits cannot be represented.
    PlanarScaled(f64),
    /// Along the straight coordinate-chart edge, at equal ellipsoidal
    /// arclength, for geographic coordinates in the typed native frame.
    Chart(
        &'a geographiclib_rs::Geodesic,
        GeographicFrame,
        Option<&'a SegmentSourceEllipsoid>,
    ),
    /// Literal coordinate-plane travel measured on a geographic spheroid.
    Literal(&'a geographiclib_rs::Geodesic, GeographicFrame),
    /// Along the source's minor great-circle arc, measured on the spheroid.
    Spherical(
        &'a geographiclib_rs::Geodesic,
        GeographicFrame,
        Option<&'a SegmentSourceEllipsoid>,
    ),
    /// Along the shortest ellipsoidal path between geographic endpoints.
    Geodesic(
        &'a geographiclib_rs::Geodesic,
        GeographicFrame,
        crate::geometry::TopologyDomain,
        Option<&'a SegmentSourceEllipsoid>,
    ),
    /// Along the constant-bearing route between geographic endpoints.
    Rhumb(
        &'a crate::crs::GeodesicMetric,
        crate::geometry::TopologyDomain,
        Option<&'a SegmentSourceEllipsoid>,
    ),
}

#[derive(Clone)]
pub(crate) enum SegmentPlacementOwned {
    Planar,
    Chart(
        geographiclib_rs::Geodesic,
        GeographicFrame,
        Option<Arc<SegmentSourceEllipsoid>>,
    ),
    Literal(geographiclib_rs::Geodesic, GeographicFrame),
    Spherical(
        geographiclib_rs::Geodesic,
        GeographicFrame,
        Option<Arc<SegmentSourceEllipsoid>>,
    ),
    Geodesic(
        geographiclib_rs::Geodesic,
        GeographicFrame,
        crate::geometry::TopologyDomain,
        Option<Arc<SegmentSourceEllipsoid>>,
    ),
    Rhumb(
        crate::crs::GeodesicMetric,
        crate::geometry::TopologyDomain,
        Option<Arc<SegmentSourceEllipsoid>>,
    ),
}

impl SegmentPlacementOwned {
    /// Prepare the selected measuring route without admitting a field surface.
    pub(crate) fn physical(
        metric: &crate::crs::GeodesicMetric,
        domain: crate::geometry::TopologyDomain,
        path: Option<crate::NavigationPath>,
    ) -> Self {
        use crate::geometry::TopologyDomain;
        let source = || {
            (domain.is_geographic() && metric.sphere.is_some()).then(|| {
                Arc::new(SegmentSourceEllipsoid {
                    measuring: metric.clone(),
                    original: OnceLock::new(),
                })
            })
        };
        match path {
            None if matches!(domain, TopologyDomain::Spherical(_)) => {
                Self::Spherical(*metric.geodesic, metric.frame, source())
            },
            None if matches!(domain, TopologyDomain::Cartesian) => {
                Self::Literal(*metric.geodesic, metric.frame)
            },
            None => Self::Chart(*metric.geodesic, metric.frame, source()),
            Some(crate::NavigationPath::Geodesic) => {
                Self::Geodesic(*metric.geodesic, metric.frame, domain, source())
            },
            Some(crate::NavigationPath::Rhumb) => Self::Rhumb(metric.clone(), domain, source()),
        }
    }

    pub(crate) fn for_segmentize(&self, length: f64, scale: f64) -> (SegmentPlacement<'_>, f64) {
        let native = length / scale;
        if matches!(self, Self::Planar) && !native.is_normal() {
            (SegmentPlacement::PlanarScaled(scale), length)
        } else {
            (self.as_borrowed(), native)
        }
    }

    pub(crate) fn as_borrowed(&self) -> SegmentPlacement<'_> {
        match self {
            Self::Planar => SegmentPlacement::Planar,
            Self::Chart(geodesic, frame, source) => {
                SegmentPlacement::Chart(geodesic, *frame, source.as_deref())
            },
            Self::Literal(geodesic, frame) => SegmentPlacement::Literal(geodesic, *frame),
            Self::Spherical(geodesic, frame, source) => {
                SegmentPlacement::Spherical(geodesic, *frame, source.as_deref())
            },
            Self::Geodesic(geodesic, frame, domain, source) => {
                SegmentPlacement::Geodesic(geodesic, *frame, *domain, source.as_deref())
            },
            Self::Rhumb(metric, domain, source) => {
                SegmentPlacement::Rhumb(metric, *domain, source.as_deref())
            },
        }
    }

    pub(crate) const fn frame(&self) -> Option<GeographicFrame> {
        match self {
            Self::Planar => None,
            Self::Chart(_, frame, _)
            | Self::Literal(_, frame)
            | Self::Spherical(_, frame, _)
            | Self::Geodesic(_, frame, ..) => Some(*frame),
            Self::Rhumb(metric, ..) => Some(metric.frame),
        }
    }
}

pub(super) struct OutputColumns {
    pub(super) xs: Vec<f64>,
    pub(super) ys: Vec<f64>,
    pub(super) zs: Option<Vec<f64>>,
    pub(super) ms: Option<Vec<f64>>,
}

impl OutputColumns {
    fn with_capacity(points: &CoordSeq, total: usize) -> Result<Self> {
        ensure_coordseq_vertex_capacity(total)?;
        Ok(Self {
            xs: Vec::with_capacity(total),
            ys: Vec::with_capacity(total),
            zs: points.zs().map(|_| Vec::with_capacity(total)),
            ms: points.ms().map(|_| Vec::with_capacity(total)),
        })
    }

    fn extend_sources(&mut self, points: &CoordSeq, range: Range<usize>) {
        self.xs.extend_from_slice(
            points
                .xs()
                .get(range.clone())
                .expect("subdivision source run belongs to the X column"),
        );
        self.ys.extend_from_slice(
            points
                .ys()
                .get(range.clone())
                .expect("subdivision source run belongs to the Y column"),
        );
        if let (Some(output), Some(column)) = (&mut self.zs, points.zs()) {
            output.extend_from_slice(
                column
                    .get(range.clone())
                    .expect("subdivision source run belongs to the Z column"),
            );
        }
        if let (Some(output), Some(column)) = (&mut self.ms, points.ms()) {
            output.extend_from_slice(
                column
                    .get(range)
                    .expect("subdivision source run belongs to the M column"),
            );
        }
    }

    pub(super) fn push_ordinates(&mut self, points: &CoordSeq, segment: usize, pieces: usize) {
        if let (Some(output), Some(column)) = (&mut self.zs, points.zs()) {
            let start = *column
                .get(segment)
                .expect("subdivision Z segment start belongs to its column");
            let end = *column
                .get(segment.wrapping_add(1))
                .expect("subdivision Z segment end belongs to its column");
            push_interpolated(output, start, end, pieces);
        }
        if let (Some(output), Some(column)) = (&mut self.ms, points.ms()) {
            let start = *column
                .get(segment)
                .expect("subdivision M segment start belongs to its column");
            let end = *column
                .get(segment.wrapping_add(1))
                .expect("subdivision M segment end belongs to its column");
            push_interpolated(output, start, end, pieces);
        }
    }

    pub(super) fn push_point(&mut self, point: Point) -> Result<()> {
        let length = self
            .xs
            .len()
            .checked_add(1)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        ensure_coordseq_vertex_capacity(length)?;
        self.xs.push(point.x);
        self.ys.push(point.y);
        if let Some(output) = &mut self.zs {
            output.push(point.z().expect("retained Z has a resolved ordinate"));
        }
        if let Some(output) = &mut self.ms {
            output.push(point.m().expect("retained M has a resolved ordinate"));
        }
        Ok(())
    }

    fn finish(self) -> Result<CoordSeq> {
        CoordSeq::try_from_vecs(self.xs, self.ys, self.zs, self.ms)
    }
}

pub(super) fn push_interpolated(output: &mut Vec<f64>, start: f64, end: f64, pieces: usize) {
    for step in 1..pieces {
        let value = interpolate_subdivision_ordinate(start, end, step as f64 / pieces as f64);
        output.push(if value.is_finite() {
            value
        } else if step <= pieces / 2 {
            start
        } else {
            end
        });
    }
}

pub(super) fn materialize<R: Route>(
    route: &mut R,
    points: &CoordSeq,
    plan: &Plan<R::Solution>,
    budget: &ExpansionBudget,
) -> Result<(CoordSeq, usize)> {
    let total = points
        .len()
        .checked_add(plan.generated)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    if plan.generated == 0 {
        return Ok((points.clone(), 0));
    }

    let mut output = OutputColumns::with_capacity(points, total)?;
    let mut copied = 0;
    let mut refined_generated = 0;
    let mut solutions = plan.solutions.iter();
    for (edge, (segment, &pieces)) in line_segments(points).zip(plan.steps.iter()).enumerate() {
        if pieces < 2 {
            continue;
        }
        output.extend_sources(points, copied..edge.wrapping_add(1));
        copied = edge.wrapping_add(1);
        let solution = *solutions
            .next()
            .expect("every split edge has one route solution");
        route.interior(
            segment,
            solution,
            pieces,
            points,
            edge,
            &mut output,
            budget,
            plan.generated,
            &mut refined_generated,
        )?;
    }
    output.extend_sources(points, copied..points.len());
    debug_assert_eq!(solutions.len(), 0);
    let generated = plan
        .generated
        .checked_add(refined_generated)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    let expected_total = points
        .len()
        .checked_add(generated)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    debug_assert_eq!(output.xs.len(), expected_total);
    debug_assert_eq!(output.ys.len(), expected_total);
    Ok((output.finish()?, generated))
}
