//! Route witnesses and selected-support search over original normal-sphere arcs.
//!
//! The source iterator owns component selection and ordering. This scan keeps
//! the selected source arc and rounded parameter for downstream stationing
//! and witness evaluation. Selected-support searches borrow canonical membership
//! and source bindings, preparing original-curve candidates only when needed.

use rstar::{AABB, Envelope as _, PointDistance, RTreeObject};

use crate::crs::{NormalDistanceCurve, PointEdgeScratch};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::clearance::ClearanceSample;
use crate::geometry::clearance::cover::TargetWitnessCover;
use crate::geometry::clearance::normal_cell::NormalCell;
use crate::geometry::constructive::normal_source_envelope;
use crate::geometry::graph::ArealLayout;
use crate::geometry::ordinates::RootId;
use crate::geometry::sources::SourcePathKind;
use crate::geometry::topology::{
    CollapsedSphericalSource, SelectedSphericalComplex, SphericalLocationIndex,
    SphericalSourceLocation, SphericalSourceSpan, SphericalSourceWalks,
};
use crate::geometry::{
    ChartMetric, DwithinOutcome, GeodesicMetric, Point, PointEdgeQuery, PointEdgeQueryResult,
    SelectedSphericalSupport, WitnessRole,
};

mod pair;
pub(crate) use pair::{
    selected_normal_nearest, selected_oblate_distance, selected_oblate_dwithin,
    selected_sphere_distance, selected_sphere_dwithin,
};

/// Whole original metric-curve enclosure, including literal endpoint images.
///
/// This is the same conditioned-basis cover used by selected normal searches;
/// it nominates original sources and never authenticates an incidence.
fn original_normal_envelope(
    curve: &NormalDistanceCurve,
    endpoints: [[f64; 3]; 2],
) -> Result<AABB<[f64; 3]>> {
    let angle = crate::geometry::ExactRational::from_dyadic(curve.arc().angle().clone())
        .round()?
        .next_up()
        * 0.5;
    let (midpoint, tangent) = curve.arc().differential(0.0);
    // For |t| <= angle, the displacement from m is bounded by
    // |v| angle + |m| angle²/2, widened for direction and bound evaluation.
    let bounds = |middle: f64, direction: f64| {
        let radius =
            (direction.abs() * angle + middle.abs() * angle * angle * 0.5 + 64.0 * f64::EPSILON)
                .next_up();
        [(middle - radius).next_down(), (middle + radius).next_up()]
    };
    let [mx, my, mz] = midpoint;
    let [tx, ty, tz] = tangent;
    let [xmin, xmax] = bounds(mx, tx);
    let [ymin, ymax] = bounds(my, ty);
    let [zmin, zmax] = bounds(mz, tz);
    let [[ax, ay, az], [bx, by, bz]] = endpoints;
    Ok(AABB::from_bounds(
        [
            xmin.min(ax).min(bx),
            ymin.min(ay).min(by),
            zmin.min(az).min(bz),
        ],
        [
            xmax.max(ax).max(bx),
            ymax.max(ay).max(by),
            zmax.max(az).max(bz),
        ],
    ))
}

/// The source position selected by a physical point-to-route search.
pub(crate) enum NormalRoutePosition {
    /// A collapsed source edge, represented by its first source record.
    Point(Point),
    /// A minor source arc and the optimizer's rounded original parameter.
    Arc {
        /// Original normal-sphere arc for within-edge arclength. The route
        /// ordinal still selects the original endpoint records.
        arc: crate::geographic::NormalArc,
        /// Rounded angular source parameter, with unqualified uncertainty.
        parameter: f64,
        /// Actual sampling role, independent of a rounded inverse parameter.
        origin: crate::geometry::PointEdgeSampleOrigin,
    },
}

/// An attained point-to-route distance estimate and its source provenance.
///
/// The estimate is not a certified lower bound for the entire route. In
/// particular, the returned parameter cannot establish M agreement with
/// another source merely by converting it to an exact arithmetic carrier.
pub(crate) struct NormalRouteWitness {
    /// Physical point-to-source distance in metres.
    pub(crate) distance: f64,
    /// Ordinal in the source iterator, including any skipped collapsed edges.
    pub(crate) ordinal: usize,
    /// Selected position on that original source.
    pub(crate) position: NormalRoutePosition,
}

impl NormalRouteWitness {
    const fn role(&self) -> WitnessRole {
        match &self.position {
            NormalRoutePosition::Arc {
                origin: crate::geometry::PointEdgeSampleOrigin::Interior,
                ..
            } => WitnessRole::Interior,
            NormalRoutePosition::Point(_) | NormalRoutePosition::Arc { .. } => WitnessRole::Point,
        }
    }

    fn precedes(&self, best: Option<&Self>) -> bool {
        best.is_none_or(|best| {
            self.distance.total_cmp(&best.distance).is_lt()
                || self.distance.total_cmp(&best.distance).is_eq()
                    && (self.role(), self.ordinal) < (best.role(), best.ordinal)
        })
    }
}

/// Search admitted original normal arcs in source order.
///
/// `include_collapsed` controls whether a zero-length edge is eligible as a
/// point. It is needed for source-measure lookup but not distance stationing.
/// Empty input, or exclusively skipped collapsed edges, returns `None`.
/// Callers admit the probe and endpoint coordinates before invoking this scan.
/// Isolated point components are not implicit in an edge iterator; callers
/// measuring mixed-dimensional support must include them separately.
pub(crate) fn point_normal_route_witness<M>(
    probe: Point,
    segments: impl IntoIterator<Item = [Point; 2]>,
    frame: GeographicFrame,
    metric: &M,
    include_collapsed: bool,
) -> Result<Option<NormalRouteWitness>>
where
    M: GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>,
{
    let mut scratch = PointEdgeScratch::new();
    let mut best: Option<NormalRouteWitness> = None;
    for (ordinal, source) in segments.into_iter().enumerate() {
        let [start, _] = source;
        let Some(curve) = NormalDistanceCurve::new(frame, source)? else {
            if include_collapsed {
                let candidate = NormalRouteWitness {
                    distance: metric.segment_length(probe, start),
                    ordinal,
                    position: NormalRoutePosition::Point(start),
                };
                if candidate.precedes(best.as_ref()) {
                    best = Some(candidate);
                }
            }
            continue;
        };
        let minimum = match metric.point_normal_arc_query(
            probe,
            &curve,
            PointEdgeQuery::Locate {
                cutoff: f64::INFINITY,
            },
            &mut scratch,
        )? {
            PointEdgeQueryResult::Minimum(minimum) => minimum,
            PointEdgeQueryResult::Excluded => continue,
            PointEdgeQueryResult::Within { .. }
            | PointEdgeQueryResult::Contact
            | PointEdgeQueryResult::Outside { .. }
            | PointEdgeQueryResult::OutsideZero { .. }
            | PointEdgeQueryResult::Unresolved { .. } => {
                unreachable!("locate queries return a minimum or exclusion")
            },
        };
        let candidate = NormalRouteWitness {
            distance: minimum.distance,
            ordinal,
            position: NormalRoutePosition::Arc {
                arc: curve.into_arc(),
                parameter: minimum.parameter,
                origin: minimum.origin,
            },
        };
        if candidate.precedes(best.as_ref()) {
            best = Some(candidate);
        }
    }
    Ok(best)
}

/// Measure a point against one already selected spherical support.
///
/// The complex remains the membership and source-provenance authority.
/// Selected boundary spans are searched on their contributing original arcs,
/// using known input images where available and unqualified node projections
/// otherwise. `None` denotes empty selected support.
pub(crate) fn point_selected_normal_distance(
    probe: Point,
    complex: &SelectedSphericalComplex,
    metric: &crate::crs::GeodesicMetric,
) -> Result<Option<f64>> {
    Ok(SelectedNormalSearch::new(complex.support_view(), metric)?
        .search(probe, None)?
        .0)
}

/// Classify a positive threshold against one selected spherical support.
pub(crate) fn point_selected_normal_dwithin(
    probe: Point,
    complex: &SelectedSphericalComplex,
    metric: &crate::crs::GeodesicMetric,
    limit: f64,
) -> Result<DwithinOutcome> {
    Ok(SelectedNormalSearch::new(complex.support_view(), metric)?
        .search(probe, Some(limit))?
        .1)
}

/// An original arc with one eligible selected section and a whole-arc bound.
struct SelectedNormalCandidate<'a> {
    geometry: SelectedNormalGeometry<'a>,
    /// Original catalog edge for source-aware witness publication.
    source: usize,
    /// Complete original source arc, never reconstructed from selected nodes.
    curve: NormalDistanceCurve,
    /// Selected endpoint identities and their known or unqualified positions.
    endpoints: [crate::crs::NormalSectionEndpoint; 2],
    /// Original source-parameter eligibility for this incidence.
    eligibility: [f64; 2],
    /// Conservative normal-space enclosure of the complete original arc.
    envelope: AABB<[f64; 3]>,
}

/// A native span and a collapsed original interval have different identities.
#[derive(Clone, Copy)]
pub(crate) enum SelectedNormalGeometry<'a> {
    /// Actual selected native carrier, retaining its original incidence scope.
    NativeSpan(SphericalSourceSpan<'a>),
    /// Union-selected original interval with coincident encoded endpoint images.
    OriginalInterval(CollapsedSphericalSource<'a>),
}

/// A selected native span with its unmodified original root and envelope.
pub(crate) struct SelectedNormalSection<'a> {
    /// Original source catalog identity, independent of native span numbering.
    pub(crate) root: RootId,
    /// Actual canonical native span ordinal; collapsed originals have no wrapper.
    pub(crate) span: usize,
    /// Original-curve restriction borrowed from the prepared candidate.
    pub(crate) section: crate::crs::NormalDistanceSection<'a>,
    /// Enclosure of original and actual native geometry for nomination.
    pub(crate) envelope: AABB<[f64; 3]>,
}

impl<'a> SelectedNormalCandidate<'a> {
    /// Retain a spherical original foot inside the selected known source interval.
    ///
    /// The selected scope is preserved for field resolution; its native carrier
    /// never becomes the geometric location of this original-source projection.
    fn original_spherical_foot(
        &self,
        section: &crate::crs::NormalDistanceSection<'_>,
        metric: &crate::crs::GeodesicMetric,
        probe: Point,
    ) -> Result<Option<(f64, crate::geographic::NormalArcPoint)>> {
        let Some(radius) = metric.spherical_radius() else {
            return Ok(None);
        };
        section.original_spherical_foot(radius, probe, self.eligibility)
    }

    /// Closest point on an original equatorial restriction of a spherical metric.
    ///
    /// Preserve the probe's original longitude rather than decoding a rounded
    /// projected ray. Outside the interval, compare genuine original endpoints
    /// before physical scalar narrowing. Native positioning declines this path.
    fn equatorial_witness(
        &self,
        section: &crate::crs::NormalDistanceSection<'_>,
        metric: &crate::crs::GeodesicMetric,
        probe: Point,
    ) -> Result<Option<(crate::geometry::ExactDyadic, NormalTargetWitness<'a>)>> {
        let Some(radius) = metric.spherical_radius() else {
            return Ok(None);
        };
        if section.original_parameter(0.0)?.is_none()
            || self.curve.source().iter().any(|point| {
                crate::geographic::Latitude::from_admitted(metric.frame, point.y)
                    .get()
                    .to_bits()
                    != 0.0_f64.to_bits()
            })
        {
            return Ok(None);
        }
        let projected = Point::new_raw_xy(probe.x, 0.0);
        if section.original_membership(projected)? == Some(true) {
            return Ok(Some((
                crate::crs::spherical_point_distance_wide(metric.frame, radius, probe, projected)?,
                NormalTargetWitness::OriginalSite { point: projected },
            )));
        }
        self.original_endpoint_witness(section, metric, probe)
    }

    /// Compare genuine whole-source controls when the spherical foot is absent.
    ///
    /// Call only after the governing foot was excluded. This also covers the
    /// nonunique perpendicular case, where either endpoint attains the minimum.
    /// Conditioning endpoints and actual Native geometry keep their own paths.
    fn original_endpoint_witness(
        &self,
        section: &crate::crs::NormalDistanceSection<'_>,
        metric: &crate::crs::GeodesicMetric,
        probe: Point,
    ) -> Result<Option<(crate::geometry::ExactDyadic, NormalTargetWitness<'a>)>> {
        let Some(radius) = metric.spherical_radius() else {
            return Ok(None);
        };
        if self
            .curve
            .whole_selected_source(self.endpoints, self.eligibility)
            .is_none()
        {
            return Ok(None);
        }
        let (Some((first_node, first)), Some((last_node, last))) = (
            section.original_control(crate::geometry::PointEdgeSampleOrigin::Start),
            section.original_control(crate::geometry::PointEdgeSampleOrigin::End),
        ) else {
            return Ok(None);
        };
        let first_distance =
            crate::crs::spherical_point_distance_wide(metric.frame, radius, probe, first)?;
        let last_distance =
            crate::crs::spherical_point_distance_wide(metric.frame, radius, probe, last)?;
        Ok(Some(if last_distance.cmp(&first_distance).is_lt() {
            (last_distance, NormalTargetWitness::OriginalPoint {
                node: last_node,
                point: last,
            })
        } else {
            (first_distance, NormalTargetWitness::OriginalPoint {
                node: first_node,
                point: first,
            })
        }))
    }

    /// Native span identity, absent for an original collapsed interval.
    const fn span_id(&self) -> Option<usize> {
        match &self.geometry {
            SelectedNormalGeometry::NativeSpan(span) => Some((span.world_dart() / 2) as usize),
            SelectedNormalGeometry::OriginalInterval(_) => None,
        }
    }

    /// Normal-space cover of the complete original arc, including the literal
    /// endpoint directions used by metric evaluation.
    fn source_envelope(
        curve: &NormalDistanceCurve,
        support: &SelectedSphericalSupport<'_>,
    ) -> Result<AABB<[f64; 3]>> {
        let [source_start, source_end] = *curve.source();
        original_normal_envelope(curve, [
            support.site_ray(source_start)?,
            support.site_ray(source_end)?,
        ])
    }

    /// Preserve genuine original control scope for ordinary measurement witnesses.
    /// A section's actual Native positioning cannot acquire an original-control receipt.
    fn source_witness(
        &self,
        section: &crate::crs::NormalDistanceSection<'_>,
        parameter: f64,
        attainment: &crate::crs::NormalSectionAttainment,
        positioning_allowance: f64,
    ) -> Result<NormalTargetWitness<'a>> {
        if let Some((node, point)) = section.original_control(attainment.origin()) {
            return Ok(NormalTargetWitness::OriginalPoint { node, point });
        }
        self.witness(parameter, attainment, positioning_allowance)
    }

    /// Retain actual native carrier identity or one scoped original interval.
    fn witness(
        &self,
        parameter: f64,
        attainment: &crate::crs::NormalSectionAttainment,
        positioning_allowance: f64,
    ) -> Result<NormalTargetWitness<'a>> {
        match &self.geometry {
            SelectedNormalGeometry::NativeSpan(span) => {
                debug_assert!(span.nodes().iter().all(|node| {
                    self.endpoints
                        .iter()
                        .any(|endpoint| endpoint.node() == *node)
                }));
                let nodes = self.endpoints.map(crate::crs::NormalSectionEndpoint::node);
                let location = match attainment {
                    crate::crs::NormalSectionAttainment::Start => {
                        span.endpoint_location(nodes[0])?
                    },
                    crate::crs::NormalSectionAttainment::End => span.endpoint_location(nodes[1])?,
                    crate::crs::NormalSectionAttainment::Interior(interior) => {
                        span.interior_location(nodes, interior.weights())?
                    },
                };
                Ok(NormalTargetWitness::Section {
                    location,
                    positioning_allowance,
                })
            },
            SelectedNormalGeometry::OriginalInterval(original) => {
                use crate::geometry::ExactDyadic;
                let first = ExactDyadic::from_f64(self.eligibility[0]);
                let original_parameter = first.clone().try_add(
                    ExactDyadic::from_f64(self.eligibility[1])
                        .try_subtract(first)?
                        .try_product(&ExactDyadic::from_f64(parameter))?,
                )?;
                let point = self.curve.source_point(&original_parameter)?;
                Ok(NormalTargetWitness::OriginalInterval {
                    selected: *original,
                    parameter: original_parameter,
                    point,
                    origin: attainment.origin(),
                })
            },
        }
    }
}

impl RTreeObject for SelectedNormalCandidate<'_> {
    type Envelope = AABB<[f64; 3]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

impl PointDistance for SelectedNormalCandidate<'_> {
    fn distance_2(&self, point: &[f64; 3]) -> f64 {
        self.envelope.distance_2(point)
    }
}

/// One selected original point or isolated native site, indexed by its normal ray.
struct SelectedNormalPoint {
    /// Selected-complex node identity for source provenance.
    node: u32,
    /// Native source-space position.
    point: Point,
    /// Canonical normal ray used for candidate ordering.
    ray: [f64; 3],
    /// The point is an original source record, rather than a projected node.
    original: bool,
}

impl RTreeObject for SelectedNormalPoint {
    type Envelope = AABB<[f64; 3]>;

    fn envelope(&self) -> Self::Envelope {
        AABB::from_point(self.ray)
    }
}

impl PointDistance for SelectedNormalPoint {
    fn distance_2(&self, point: &[f64; 3]) -> f64 {
        self.ray.distance_2(point)
    }
}

/// Original target identity for a point-to-selected-support witness.
pub(crate) enum NormalTargetWitness<'a> {
    /// The query point itself belongs to the selected target support.
    Covered,
    /// Original-coordinate membership at this point, without a native receipt.
    OriginalSite { point: Point },
    /// Original curve foot with a retained source parameter and selected field scope.
    OriginalProjection {
        /// Real selected carrier or original-only interval supplying field scope.
        scope: SelectedNormalGeometry<'a>,
        /// Original source root whose retained parameter is already available.
        source: usize,
        /// Original foot before source-parameter and XY publication loss.
        foot: crate::geographic::NormalArcFoot,
    },
    /// Actual native source location and its numerical positioning allowance.
    Section {
        /// Actual native carrier location, independent of the original inverse.
        location: SphericalSourceLocation<'a>,
        /// Rendering allowance, not a source-parameter accuracy claim.
        positioning_allowance: f64,
    },
    /// Numerical position on one selected collapsed source interval. Its
    /// parameter remains unqualified even when it rounds to an endpoint.
    OriginalInterval {
        selected: CollapsedSphericalSource<'a>,
        parameter: crate::geometry::ExactDyadic,
        point: Point,
        /// Actual evaluator origin, independent of a rounded inverse parameter.
        origin: crate::geometry::PointEdgeSampleOrigin,
    },
    /// A genuine original site, which can differ from other inputs at its node.
    OriginalPoint { node: u32, point: Point },
    /// An isolated native node without an original-position receipt.
    Point { node: u32, point: Point },
}

impl NormalTargetWitness<'_> {
    /// Render only the geometric position; source fields retain their own receipt.
    fn point_xy(&self, probe: Point) -> Result<Point> {
        match self {
            Self::Covered => Ok(probe.to_xy()),
            Self::OriginalSite { point }
            | Self::OriginalPoint { point, .. }
            | Self::Point { point, .. }
            | Self::OriginalInterval { point, .. } => Ok(point.to_xy()),
            Self::Section { location, .. } => location.point_xy(),
            Self::OriginalProjection { foot, .. } => Ok(foot.point.to_xy()),
        }
    }

    /// Compare a published spherical pair before physical scalar narrowing.
    fn spherical_distance(
        &self,
        metric: &crate::crs::GeodesicMetric,
        probe: Point,
    ) -> Result<Option<crate::geometry::ExactDyadic>> {
        metric
            .spherical_radius()
            .map(|radius| {
                crate::crs::spherical_point_distance_wide(
                    metric.frame,
                    radius,
                    probe,
                    self.point_xy(probe)?,
                )
            })
            .transpose()
    }
}

/// Order ordinary witnesses across underflow/overflow ties in reported distance.
///
/// Published positions break spherical scalar ties; their source locators and
/// pre-publication field inverses remain unchanged.
fn witness_improves(
    metric: &crate::crs::GeodesicMetric,
    probe: Point,
    distance: f64,
    candidate: &NormalTargetWitness<'_>,
    best: f64,
    previous: Option<&NormalTargetWitness<'_>>,
) -> Result<bool> {
    if distance < best || previous.is_none() {
        return Ok(true);
    }
    if !distance.total_cmp(&best).is_eq() {
        return Ok(false);
    }
    let (Some(candidate), Some(previous)) = (
        candidate.spherical_distance(metric, probe)?,
        previous
            .expect("an existing witness was checked")
            .spherical_distance(metric, probe)?,
    ) else {
        return Ok(false);
    };
    Ok(candidate.cmp(&previous).is_lt())
}

/// One selected geometric source location and its numerical positioning evidence.
pub(crate) struct NormalLocatedSource<'a> {
    pub(crate) location: SphericalSourceLocation<'a>,
    /// Numerical rendering of that retained location, never an incidence proof.
    pub(crate) point: Point,
}

/// Input admission and source-order policy enter the shared query together.
#[derive(Clone, Copy)]
enum NormalQueryMode<'q, 'source> {
    Ordinary,
    /// The same native query has established that this input is outside source
    /// support. Its nearest location uses earliest original occurrence ties.
    SourceOutside(&'q SphericalSourceWalks<'source>),
}

/// Reusable metric search over one selected support.
///
/// Membership and node identity remain owned by the view's external cells; the tree only
/// nominates original curves whose selected sections might improve a query.
pub(crate) struct SelectedNormalSearch<'a> {
    /// Canonical topology and original source bindings.
    support: SelectedSphericalSupport<'a>,
    /// Selected physical metric retained for every query in this operation.
    metric: &'a crate::crs::GeodesicMetric,
    /// Borrowed native closed-support membership query.
    query: gometry_spherical_sys::SelectedQuery<'a>,
    /// Lazily prepared selected arcs and point-site provenance.
    prepared: std::cell::OnceCell<PreparedSelectedNormal<'a>>,
    /// Native feature identity lookup, needed only for actual source locations.
    locations: std::cell::OnceCell<SphericalLocationIndex<'a>>,
    /// Reusable point-to-curve optimizer storage.
    scratch: PointEdgeScratch,
}

/// Prepared source curves and point-site storage for selected queries.
struct PreparedSelectedNormal<'a> {
    /// Original arcs bounding selected source sections.
    candidates: crate::geometry::BulkRTree<SelectedNormalCandidate<'a>>,
    /// Original points and isolated native sites in their metric candidate tree.
    points: Option<crate::geometry::BulkRTree<SelectedNormalPoint>>,
    /// Spans lacking usable source images, with the original root when known.
    /// Each caller scopes uncertainty with the same predicate as candidates.
    missing_spans: Vec<(usize, Option<usize>)>,
    /// Unit-scale ellipsoid for source-section conditioning.
    unit_geodesic: geographiclib_rs::Geodesic,
}

/// One source's membership query, original sections and isolated site support.
pub(crate) struct SelectedNormalSourceParts<'a> {
    /// Retains the shared storage backing each prepared original curve section.
    pub(crate) sections: SelectedNormalSections<'a>,
    /// The sole selected-support native query, transferred without rebuilding it.
    pub(crate) query: gometry_spherical_sys::SelectedQuery<'a>,
    /// Selected point sites with a flag distinguishing literal originals from native proxies.
    pub(crate) points: Vec<(Point, bool)>,
}

/// Prepared original sections after transferring the source's native query.
pub(crate) struct SelectedNormalSections<'a> {
    prepared: PreparedSelectedNormal<'a>,
}

impl SelectedNormalSections<'_> {
    /// Borrow each original selected curve section from its retained owner.
    pub(crate) fn sections(
        &self,
    ) -> impl Iterator<Item = Result<crate::crs::NormalDistanceSection<'_>>> {
        self.prepared.candidates.iter().map(|candidate| {
            crate::crs::NormalDistanceSection::new(
                &candidate.curve,
                candidate.endpoints,
                candidate.eligibility,
                &self.prepared.unit_geodesic,
            )
        })
    }
}

impl<'a> SelectedNormalSearch<'a> {
    /// Borrow a selected support and its measuring surface for repeated queries.
    pub(crate) fn new(
        support: SelectedSphericalSupport<'a>,
        metric: &'a crate::crs::GeodesicMetric,
    ) -> Result<Self> {
        let query = support.selected_query()?;
        Ok(Self {
            support,
            metric,
            query,
            prepared: std::cell::OnceCell::new(),
            locations: std::cell::OnceCell::new(),
            scratch: PointEdgeScratch::new(),
        })
    }

    /// Transfer the sole native query and the prepared original sections.
    ///
    /// This consumes the search so an area-source traversal can retain the
    /// same query for membership while borrowing its immutable curve storage.
    pub(crate) fn into_source_parts(mut self) -> Result<SelectedNormalSourceParts<'a>> {
        let points = self.point_sites()?;
        let prepared = self.prepare()?;
        if !prepared.missing_spans.is_empty() {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "distance",
            ));
        }
        let Self {
            query, prepared, ..
        } = self;
        let prepared = prepared
            .into_inner()
            .expect("source preparation was established");
        Ok(SelectedNormalSourceParts {
            sections: SelectedNormalSections { prepared },
            query,
            points,
        })
    }

    /// Borrow the selected layout and original identities retained by this search.
    pub(crate) const fn support(&self) -> &SelectedSphericalSupport<'a> {
        &self.support
    }

    /// The measuring surface retained with this selected support.
    pub(crate) const fn metric(&self) -> &'a crate::crs::GeodesicMetric {
        self.metric
    }

    /// Change only the scale of the measuring surface while retaining the
    /// selected cells, native query, source candidates and optimizer scratch.
    pub(crate) fn rebind_scale(&mut self, metric: &'a crate::crs::GeodesicMetric) {
        debug_assert_eq!(self.metric.frame, metric.frame);
        debug_assert_eq!(
            self.metric.geodesic.f.to_bits(),
            metric.geodesic.f.to_bits()
        );
        debug_assert_eq!(self.metric.sphere.is_some(), metric.sphere.is_some());
        self.metric = metric;
    }

    /// Test contact between two retained closed supports in the same frame.
    pub(crate) fn intersects(&mut self, other: &mut SelectedNormalSearch<'_>) -> Result<bool> {
        self.query
            .intersects(&mut other.query)
            .map_err(crate::geometry::GeometryErrorKind::native_message)
    }

    /// Find one numerical contact and both selected source features.
    pub(crate) fn contact(
        &mut self,
        other: &mut SelectedNormalSearch<'_>,
    ) -> Result<Option<gometry_spherical_sys::SelectedContact>> {
        self.query
            .contact(&mut other.query)
            .map_err(crate::geometry::GeometryErrorKind::native_message)
    }

    /// Test point membership without preparing metric candidates.
    pub(crate) fn covers_point(&mut self, point: Point) -> Result<bool> {
        let ray = self.support.site_ray(point)?;
        let covered = self.covers_ray(ray)?;
        Ok(self.original_linear_coverage(point)?.unwrap_or(covered))
    }

    /// Prove that a whole normal cell lies inside the selected support.
    pub(crate) fn covers_cell(&mut self, cell: NormalCell) -> Result<bool> {
        cell.covered(&mut self.query)
    }

    /// Conservatively test a normal cell against this same selected query.
    pub(crate) fn may_intersect_cell(&mut self, cell: NormalCell) -> Result<bool> {
        cell.may_intersect(&mut self.query)
    }

    fn covers_ray(&mut self, ray: [f64; 3]) -> Result<bool> {
        // SAFETY: callers obtain this ray from the borrowed support's codec.
        unsafe {
            self.query
                .covers_point(gometry_spherical_sys::Ray { coordinates: ray })
        }
        .map_err(crate::geometry::GeometryErrorKind::native_message)
    }

    /// Original-coordinate membership where all contributing primitives can
    /// settle it. Native ray coverage remains a separate topology observation.
    fn original_linear_coverage(&mut self, probe: Point) -> Result<Option<bool>> {
        if !matches!(self.support.layout().areal, ArealLayout::Empty) {
            return Ok(None);
        }
        self.prepare()?;
        self.resolve_points(self.metric.frame)?;
        let prepared = self
            .prepared
            .get()
            .expect("selected candidates are prepared");
        let mut unknown = !prepared.missing_spans.is_empty();
        for candidate in &prepared.candidates {
            let section = match crate::crs::NormalDistanceSection::new(
                &candidate.curve,
                candidate.endpoints,
                candidate.eligibility,
                &prepared.unit_geodesic,
            ) {
                Ok(section) => section,
                Err(error)
                    if matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                        )
                    ) =>
                {
                    unknown = true;
                    continue;
                },
                Err(error) => return Err(error),
            };
            match section.original_membership(probe)? {
                Some(true) => return Ok(Some(true)),
                Some(false) => {},
                None => unknown = true,
            }
        }
        for point in prepared
            .points
            .as_ref()
            .expect("selected points are resolved")
        {
            if !point.original {
                unknown = true;
            } else if self.metric.frame.same_spherical_site(probe, point.point)? {
                return Ok(Some(true));
            }
        }
        Ok((!unknown).then_some(false))
    }

    /// Materialize original-arc candidates once they are needed.
    fn prepare(&self) -> Result<&PreparedSelectedNormal<'a>> {
        let complex = &self.support;
        let metric = self.metric;
        self.prepared.get_or_try_init(|| {
            let known = selected_known_normal_endpoints(complex)?;
            let mut entries = Vec::new();
            let mut missing_spans = Vec::new();
            let mut visit = |span: SphericalSourceSpan<'a>| -> Result<()> {
                let mut contributed = false;
                let span_id = (span.world_dart() / 2) as usize;
                for (source, eligibility, forward) in span.eligible_sources() {
                    contributed = true;
                    let Some((_, path)) = complex.sources().original_edge_path(source) else {
                        missing_spans.push((span_id, Some(source)));
                        continue;
                    };
                    let Some(curve) =
                        NormalDistanceCurve::new(metric.frame, path.edge_points(source))?
                    else {
                        missing_spans.push((span_id, Some(source)));
                        continue;
                    };
                    let mut nodes = span.nodes();
                    if !forward {
                        nodes.reverse();
                    }
                    let [start, end] = nodes;
                    let endpoints = [
                        selected_normal_endpoint(complex, source, start, &known),
                        selected_normal_endpoint(complex, source, end, &known),
                    ];
                    let [Ok(first), Ok(second)] = endpoints else {
                        missing_spans.push((span_id, Some(source)));
                        continue;
                    };
                    let mut envelope = SelectedNormalCandidate::source_envelope(&curve, complex)?;
                    envelope.merge(&normal_source_envelope(
                        span.nodes().map(|node| complex.node(node).1),
                    ));
                    entries.push(SelectedNormalCandidate {
                        geometry: SelectedNormalGeometry::NativeSpan(span),
                        source,
                        curve,
                        endpoints: [first, second],
                        eligibility,
                        envelope,
                    });
                }
                if !contributed {
                    missing_spans.push((span_id, None));
                }
                Ok(())
            };
            for span in complex.spans() {
                visit(span)?;
            }
            for original in complex.collapsed_sources() {
                let binding = original.binding();
                let source = binding.root().index();
                let eligibility = binding
                    .interval()
                    .expect("collapsed source is an edge fragment");
                let (_, path) = complex
                    .sources()
                    .original_edge_path(source)
                    .expect("a selected fragment retains its original edge");
                let Some(curve) = NormalDistanceCurve::new(metric.frame, path.edge_points(source))?
                else {
                    // A truly constant source remains in the isolated-point
                    // inventory; it does not need a positive-length interval.
                    continue;
                };
                let envelope = SelectedNormalCandidate::source_envelope(&curve, complex)?;
                entries.push(SelectedNormalCandidate {
                    geometry: SelectedNormalGeometry::OriginalInterval(original),
                    source,
                    curve,
                    endpoints: eligibility.map(|parameter| {
                        crate::crs::NormalSectionEndpoint::Known {
                            node: original.node(),
                            parameter,
                        }
                    }),
                    eligibility,
                    envelope,
                });
            }
            Ok(PreparedSelectedNormal {
                candidates: crate::geometry::BulkRTree::bulk_load_with_params(entries),
                points: None,
                missing_spans,
                unit_geodesic: geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f),
            })
        })
    }

    fn resolve_points(&mut self, frame: GeographicFrame) -> Result<()> {
        let complex = &self.support;
        let point_nodes = &complex.layout().points;
        let prepared = self
            .prepared
            .get_mut()
            .expect("selected candidates are prepared");
        if prepared.points.is_none() {
            let sources = complex.sources();
            let edge_count = sources.edge_count();
            let original_sites = complex.original_sites();
            let original_union = original_sites.is_some();
            let mut entries =
                Vec::with_capacity(original_sites.as_ref().map_or(0, Vec::len).wrapping_add(
                    if original_union && edge_count == 0 {
                        0
                    } else {
                        point_nodes.len()
                    },
                ));
            if let Some(sites) = original_sites {
                for (node, point) in sites {
                    entries.push(SelectedNormalPoint {
                        node,
                        point,
                        ray: complex.site_ray(point)?,
                        original: true,
                    });
                }
            }
            if original_union && edge_count == 0 {
                // Original point-only unions need no native proxy pass.
                prepared.points = Some(crate::geometry::BulkRTree::bulk_load_with_params(entries));
                return Ok(());
            }
            let context: crate::geometry::SourceArcContext<'_, '_> =
                crate::geometry::SourceArcContext::new(
                    crate::geometry::TopologyDomain::Spherical(frame),
                    None,
                );
            let points = complex.resolve_sites(
                point_nodes,
                crate::geometry::CoordinateAxes::XY,
                None,
                &context,
            )?;
            let mut bindings = Vec::new();
            for (&node, projected) in point_nodes.iter().zip(points) {
                let mut found_original = false;
                for binding in complex.node_bindings(node, &mut bindings) {
                    let root = binding.root();
                    let source = root.index();
                    let Some(images) = complex.original_images(root) else {
                        continue;
                    };
                    if source >= edge_count {
                        if original_union {
                            // Already staged from each actual original Point
                            // fragment, including points absorbed by linework.
                            found_original = true;
                            continue;
                        }
                        let point = sources
                            .points
                            .get(source.wrapping_sub(edge_count))
                            .expect("point binding names an admitted source")
                            .point;
                        entries.push(SelectedNormalPoint {
                            node,
                            point,
                            ray: complex.site_ray(point)?,
                            original: true,
                        });
                        found_original = true;
                    } else if let Some((_, path)) = sources.original_edge_path(source)
                        && matches!(path.kind, SourcePathKind::Line { .. })
                    {
                        for (image, point) in images.into_iter().zip(path.edge_points(source)) {
                            if image == node {
                                entries.push(SelectedNormalPoint {
                                    node,
                                    point,
                                    ray: complex.site_ray(point)?,
                                    original: true,
                                });
                                found_original = true;
                            }
                        }
                    }
                }
                if !found_original {
                    entries.push(SelectedNormalPoint {
                        node,
                        point: projected,
                        ray: complex.site_ray(projected)?,
                        original: false,
                    });
                }
            }
            prepared.points = Some(crate::geometry::BulkRTree::bulk_load_with_params(entries));
        }
        Ok(())
    }

    /// Visit original source sections selected into this closed support.
    ///
    /// Each section borrows its original curve and the provider's unit-scale
    /// geodesic. A failed preparation or an unrepresentable selected span is
    /// yielded as an error rather than silently omitting part of the support.
    pub(crate) fn source_sections(
        &self,
    ) -> impl Iterator<Item = Result<crate::crs::NormalDistanceSection<'_>>> {
        self.source_sections_with_whole_arcs()
            .map(|entry| entry.map(|(section, _)| section))
    }

    /// Lend the section and, when it retains the complete authored arc, its
    /// literal endpoint pair. A narrowed or projected section has no such key.
    pub(super) fn source_sections_with_whole_arcs(
        &self,
    ) -> impl Iterator<Item = Result<(crate::crs::NormalDistanceSection<'_>, Option<[Point; 2]>)>>
    {
        self.source_candidates_matching(|_| true).map(|entry| {
            let (candidate, unit) = entry?;
            Ok((
                crate::crs::NormalDistanceSection::new(
                    &candidate.curve,
                    candidate.endpoints,
                    candidate.eligibility,
                    unit,
                )?,
                candidate
                    .curve
                    .whole_selected_source(candidate.endpoints, candidate.eligibility),
            ))
        })
    }

    /// Lend the keys of complete target arcs without building sampler sections.
    /// Missing or restricted candidates cannot prove whole-arc coverage.
    pub(super) fn whole_arc_keys(&self) -> Result<impl Iterator<Item = [Point; 2]> + '_> {
        Ok(self.prepare()?.candidates.iter().filter_map(|candidate| {
            candidate
                .curve
                .whole_selected_source(candidate.endpoints, candidate.eligibility)
        }))
    }

    /// Borrow only actual native-span candidates accepted by this predicate.
    /// Original collapsed intervals have no span ID and are excluded.
    pub(crate) fn source_sections_where<'view>(
        &'view self,
        eligible: impl Fn(usize) -> bool + 'view,
    ) -> impl Iterator<Item = Result<SelectedNormalSection<'view>>> + 'view {
        self.source_candidates_matching(move |span| span.is_some_and(&eligible))
            .map(|entry| {
                let (candidate, unit) = entry?;
                Ok(SelectedNormalSection {
                    root: RootId::from_index(
                        u32::try_from(candidate.source).expect("admitted original root width"),
                    ),
                    span: candidate
                        .span_id()
                        .expect("filtered sections are native spans"),
                    section: crate::crs::NormalDistanceSection::new(
                        &candidate.curve,
                        candidate.endpoints,
                        candidate.eligibility,
                        unit,
                    )?,
                    envelope: candidate.envelope,
                })
            })
    }

    fn source_candidates_matching<'view>(
        &'view self,
        eligible: impl Fn(Option<usize>) -> bool + 'view,
    ) -> impl Iterator<
        Item = Result<(
            &'view SelectedNormalCandidate<'a>,
            &'view geographiclib_rs::Geodesic,
        )>,
    > + 'view {
        let mut error = None;
        let mut candidates = match self.prepare() {
            Ok(prepared) => {
                if prepared
                    .missing_spans
                    .iter()
                    .any(|&(span, _)| eligible(Some(span)))
                {
                    error = Some(crate::geometry::GeometryErrorKind::unrepresentable_output(
                        "distance",
                    ));
                }
                Some((prepared.candidates.iter(), &prepared.unit_geodesic))
            },
            Err(failure) => {
                error = Some(failure);
                None
            },
        };
        std::iter::from_fn(move || {
            if let Some(error) = error.take() {
                return Some(Err(error));
            }
            let (candidates, unit) = candidates.as_mut()?;
            candidates
                .find(|candidate| eligible(candidate.span_id()))
                .map(|candidate| Ok((candidate, *unit)))
        })
    }

    /// Original Point components and selected isolated native sites.
    ///
    /// The boolean distinguishes actual original positions from native proxies.
    /// Original components remain present when native dimensional absorption
    /// would otherwise replace a distinct site by rounded line or area support.
    pub(crate) fn point_sites(&mut self) -> Result<Vec<(Point, bool)>> {
        self.prepare()?;
        self.resolve_points(self.metric.frame)?;
        Ok(self
            .prepared
            .get()
            .expect("selected candidates are prepared")
            .points
            .as_ref()
            .expect("selected points are resolved")
            .iter()
            .map(|point| (point.point, point.original))
            .collect())
    }

    /// Whether every selected endpoint has an original, rather than projected,
    /// source position suitable for an attained endpoint sweep.
    pub(crate) fn boundary_endpoints_are_original(&mut self) -> Result<bool> {
        self.prepare()?;
        self.resolve_points(self.metric.frame)?;
        let prepared = self
            .prepared
            .get()
            .expect("selected candidates are prepared");
        Ok(prepared.missing_spans.is_empty()
            && prepared.candidates.iter().all(|candidate| {
                candidate.endpoints.iter().all(|endpoint| {
                    matches!(endpoint, crate::crs::NormalSectionEndpoint::Known { .. })
                })
            })
            && prepared
                .points
                .as_ref()
                .expect("selected points are resolved")
                .iter()
                .all(|point| point.original))
    }

    /// Visit every selected boundary witness, stopping only on failure.
    fn try_for_each_boundary_point(
        &mut self,
        mut visit: impl FnMut(Point) -> Result<()>,
    ) -> Result<()> {
        let std::ops::ControlFlow::Continue(()): std::ops::ControlFlow<std::convert::Infallible> =
            self.visit_boundary_points(|point| visit(point).map(std::ops::ControlFlow::Continue))?;
        Ok(())
    }

    /// Visit selected boundary witnesses, returning the callback's early-stop value
    /// or completion. Errors encountered before stopping propagate to the caller.
    pub(crate) fn visit_boundary_points<B>(
        &mut self,
        mut visit: impl FnMut(Point) -> Result<std::ops::ControlFlow<B>>,
    ) -> Result<std::ops::ControlFlow<B>> {
        self.prepare()?;
        let prepared = self
            .prepared
            .get()
            .expect("selected candidates are prepared");
        for candidate in &prepared.candidates {
            let section = crate::crs::NormalDistanceSection::new(
                &candidate.curve,
                candidate.endpoints,
                candidate.eligibility,
                &prepared.unit_geodesic,
            )?;
            for parameter in [0.0, 1.0] {
                if let std::ops::ControlFlow::Break(value) =
                    visit(section.source_point(parameter)?)?
                {
                    return Ok(std::ops::ControlFlow::Break(value));
                }
            }
        }
        if !prepared.missing_spans.is_empty() {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "distance",
            ));
        }
        let frame = self.metric.frame;
        self.resolve_points(frame)?;
        for point in self
            .prepared
            .get()
            .expect("selected candidates are prepared")
            .points
            .as_ref()
            .expect("selected points are resolved")
        {
            if let std::ops::ControlFlow::Break(value) = visit(point.point)? {
                return Ok(std::ops::ControlFlow::Break(value));
            }
        }
        Ok(std::ops::ControlFlow::Continue(()))
    }

    /// Search this selected support using the requested metric and threshold.
    pub(crate) fn search(
        &mut self,
        probe: Point,
        limit: Option<f64>,
    ) -> Result<(Option<f64>, DwithinOutcome)> {
        if limit.is_some_and(|limit| limit.is_infinite() && limit.is_sign_positive()) {
            self.support.site_ray(probe)?;
            let layout = self.support.layout();
            let empty = matches!(&layout.areal, ArealLayout::Empty)
                && layout.lines.is_empty()
                && layout.points.is_empty();
            return Ok((
                None,
                if empty {
                    DwithinOutcome::Outside
                } else {
                    DwithinOutcome::Within
                },
            ));
        }
        let (bounds, outcome, _) = self.query::<false>(probe, limit, None, None)?;
        Ok((bounds.map(|bounds| bounds.estimate), outcome))
    }

    /// Estimate distance to the complete selected support in physical metres.
    ///
    /// A nonnegative finite `absolute_error` requests a numerical gap; zero
    /// asks for the highest practical refinement. Bounds remain wide when
    /// source projection, backend allowance or search work cannot settle it.
    pub(crate) fn search_bounds(
        &mut self,
        probe: Point,
        absolute_error: f64,
    ) -> Result<crate::geometry::NearestDistanceBounds> {
        debug_assert!(absolute_error.is_finite() && absolute_error >= 0.0);
        let (bounds, ..) = self.query::<false>(probe, None, Some(absolute_error), None)?;
        Ok(bounds.unwrap_or(crate::geometry::NearestDistanceBounds::EMPTY))
    }

    /// Refine only eligible original boundary sections, with the ordinary BVH
    /// and point-curve minimizer. Area/line membership shortcuts and isolated
    /// sites are excluded. Eligibility stays fixed throughout the operation.
    pub(crate) fn boundary_search_bounds_where(
        &mut self,
        probe: Point,
        absolute_error: Option<f64>,
        eligible: &dyn Fn(usize) -> bool,
    ) -> Result<crate::geometry::NearestDistanceBounds> {
        debug_assert!(absolute_error.is_none_or(|error| error.is_finite() && error >= 0.0));
        let selection = |_, span| eligible(span);
        let (bounds, ..) = self.query::<false>(probe, None, absolute_error, Some(&selection))?;
        Ok(
            bounds.map_or(crate::geometry::NearestDistanceBounds::EMPTY, |bounds| {
                if absolute_error.is_none() {
                    crate::geometry::NearestDistanceBounds::unknown(bounds.estimate)
                } else {
                    bounds
                }
            }),
        )
    }

    /// Search original boundary contributors, retaining their root identities.
    /// Endpoint incidence is an original-edge rule, never a noded-span rule.
    pub(in crate::geometry) fn feature_boundary_witness(
        &mut self,
        probe: Point,
        eligible: &dyn Fn(usize, usize) -> bool,
    ) -> Result<ClearanceSample<Option<NormalTargetWitness<'a>>>> {
        let selection =
            |source: Option<usize>, span| source.is_none_or(|source| eligible(source, span));
        if self
            .prepare()?
            .missing_spans
            .iter()
            .any(|&(span, source)| selection(source, span))
        {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "minimum_clearance",
            ));
        }
        let floor = self
            .metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0);
        let error = floor.is_finite().then_some(floor);
        let (bounds, outcome, witness) =
            self.query::<true>(probe, None, error, Some(&selection))?;
        if outcome == DwithinOutcome::Unresolved {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "minimum_clearance",
            ));
        }
        Ok(ClearanceSample {
            bounds: bounds
                .map_or(crate::geometry::NearestDistanceBounds::EMPTY, |bounds| {
                    if error.is_none() {
                        crate::geometry::NearestDistanceBounds::unknown(bounds.estimate)
                    } else {
                        bounds
                    }
                })
                .into(),
            witness,
        })
    }

    /// Retain the original target contributor selected by the nearest query.
    pub(crate) fn search_witness(
        &mut self,
        probe: Point,
        absolute_error: Option<f64>,
    ) -> Result<ClearanceSample<Option<NormalTargetWitness<'a>>>> {
        let (bounds, _, witness) = self.query::<true>(probe, None, absolute_error, None)?;
        let contact = match &witness {
            Some(NormalTargetWitness::Covered) => true,
            Some(NormalTargetWitness::OriginalSite { point }) => {
                self.metric.frame.same_spherical_site(probe, *point)?
            },
            _ => false,
        };
        let bounds = if absolute_error.is_none() {
            bounds.map_or(crate::geometry::NearestDistanceBounds::EMPTY, |bounds| {
                if contact {
                    crate::geometry::NearestDistanceBounds::ZERO
                } else {
                    crate::geometry::NearestDistanceBounds::unknown(bounds.estimate)
                }
            })
        } else {
            bounds.unwrap_or(crate::geometry::NearestDistanceBounds::EMPTY)
        };
        Ok(ClearanceSample {
            bounds: bounds.into(),
            witness,
        })
    }

    /// Locate one input on this unchanged lineal source. Incidence comes from
    /// the native input query; numerical minima retain their owned span and
    /// actual geometric attainment rather than re-admitting sampled points.
    pub(crate) fn locate_source(
        &mut self,
        probe: Point,
        tolerance: f64,
        walks: &SphericalSourceWalks<'a>,
    ) -> Result<Option<NormalLocatedSource<'a>>> {
        let ray = self.support.site_ray(probe)?;
        // SAFETY: the same support's codec admits this original input. Native
        // preparation borrows its unchanged rays; no sampled metric point is
        // routed through this input-incidence entry point.
        let feature = unsafe {
            self.query
                .locate_source_point(gometry_spherical_sys::Ray { coordinates: ray })
        }
        .map_err(crate::geometry::GeometryErrorKind::native_message)?;
        if let Some(feature) = feature {
            let location = match feature {
                gometry_spherical_sys::SelectedContactFeature::Interior => {
                    return Err(crate::geometry::GeometryErrorKind::LinealRequired.into());
                },
                gometry_spherical_sys::SelectedContactFeature::Node(node) => {
                    self.support.source_point_node(node)
                },
                gometry_spherical_sys::SelectedContactFeature::Edge(_) => self
                    .locations
                    .get_or_try_init(|| self.support.source_location_index())?
                    .admitted_location(feature, probe)?
                    .expect("lineal input incidence has an owned source location"),
            };
            let point = location.point_xy()?;
            return Ok(Some(NormalLocatedSource { location, point }));
        }
        if tolerance.abs().to_bits() == 0 {
            return Ok(None);
        }
        let (bounds, _, witness) = self.query_with_mode::<true>(
            probe,
            None,
            None,
            None,
            NormalQueryMode::SourceOutside(walks),
        )?;
        let Some(witness) = witness else {
            return Ok(None);
        };
        let estimate = bounds
            .expect("an attained source location has a measurement")
            .estimate;
        let (location, positioning_allowance) = match witness {
            NormalTargetWitness::Section {
                location,
                positioning_allowance,
                ..
            } => (location, positioning_allowance),
            NormalTargetWitness::Point { node, point } => {
                let location = self.support.source_point_node(node);
                let allowance = self.metric.segment_length(point, location.point_xy()?)
                    + self
                        .metric
                        .geodesic_numerical_policy()
                        .evaluation_allowance(4.0);
                (location, allowance)
            },
            NormalTargetWitness::OriginalSite { .. }
            | NormalTargetWitness::OriginalPoint { .. }
            | NormalTargetWitness::OriginalProjection { .. }
            | NormalTargetWitness::OriginalInterval { .. } => {
                unreachable!("outside-source queries admit only actual native locations")
            },
            NormalTargetWitness::Covered => {
                unreachable!("input absence was retained by this query")
            },
        };
        // Compare the actual constructed native source position. Its numerical
        // metric estimate and rendering allowance remain separate evidence.
        let point = location.point_xy()?;
        let actual = self.metric.segment_length(probe, point);
        if actual.is_nan()
            || positioning_allowance.is_finite()
                && (actual - estimate).abs() > positioning_allowance
        {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "split source correspondence",
            ));
        }
        Ok((actual <= tolerance).then_some(NormalLocatedSource { location, point }))
    }

    fn witness_location(&self, witness: &NormalTargetWitness<'a>) -> SphericalSourceLocation<'a> {
        match witness {
            NormalTargetWitness::Section { location, .. } => location.clone(),
            NormalTargetWitness::Point { node, .. } => self.support.source_point_node(*node),
            NormalTargetWitness::OriginalSite { .. }
            | NormalTargetWitness::OriginalPoint { .. }
            | NormalTargetWitness::OriginalProjection { .. }
            | NormalTargetWitness::OriginalInterval { .. } => {
                unreachable!("source ordering admits only actual native locations")
            },
            NormalTargetWitness::Covered => {
                unreachable!("covered witnesses are returned before candidate search")
            },
        }
    }

    fn source_precedes(
        &self,
        mode: NormalQueryMode<'_, 'a>,
        next: &NormalTargetWitness<'a>,
        previous: Option<&NormalTargetWitness<'a>>,
    ) -> Result<bool> {
        let Some(previous) = previous else {
            return Ok(true);
        };
        match mode {
            NormalQueryMode::Ordinary => Ok(false),
            NormalQueryMode::SourceOutside(walks) => Ok(walks
                .compare_locations(
                    &self.witness_location(next),
                    &self.witness_location(previous),
                )?
                .is_lt()),
        }
    }

    fn query<const WITNESS: bool>(
        &mut self,
        probe: Point,
        limit: Option<f64>,
        absolute_error: Option<f64>,
        boundary: Option<&dyn Fn(Option<usize>, usize) -> bool>,
    ) -> Result<(
        Option<crate::geometry::NearestDistanceBounds>,
        DwithinOutcome,
        Option<NormalTargetWitness<'a>>,
    )> {
        self.query_with_mode::<WITNESS>(
            probe,
            limit,
            absolute_error,
            boundary,
            NormalQueryMode::Ordinary,
        )
    }

    fn query_with_mode<const WITNESS: bool>(
        &mut self,
        probe: Point,
        limit: Option<f64>,
        absolute_error: Option<f64>,
        boundary: Option<&dyn Fn(Option<usize>, usize) -> bool>,
        mode: NormalQueryMode<'_, 'a>,
    ) -> Result<(
        Option<crate::geometry::NearestDistanceBounds>,
        DwithinOutcome,
        Option<NormalTargetWitness<'a>>,
    )> {
        let metric = self.metric;
        let ray = self.support.site_ray(probe)?;
        let literal_points_only = {
            let layout = self.support.layout();
            matches!(&layout.areal, ArealLayout::Empty)
                && layout.lines.is_empty()
                && self.support.sources().edge_count() == 0
        };
        if matches!(mode, NormalQueryMode::Ordinary)
            && boundary.is_none()
            && limit == Some(0.0)
            && literal_points_only
        {
            self.prepare()?;
            self.resolve_points(metric.frame)?;
            let points = self
                .prepared
                .get()
                .expect("selected candidates are prepared")
                .points
                .as_ref()
                .expect("selected points are resolved");
            let mut outcome = DwithinOutcome::Outside;
            for candidate in points {
                if candidate.original {
                    if metric.frame.same_spherical_site(probe, candidate.point)? {
                        return Ok((None, DwithinOutcome::Within, None));
                    }
                } else {
                    outcome = outcome.combine(DwithinOutcome::Unresolved);
                }
            }
            return Ok((None, outcome, None));
        }
        let covered = matches!(mode, NormalQueryMode::Ordinary)
            && boundary.is_none()
            && !literal_points_only
            && self.covers_ray(ray)?;
        let original_linework =
            !literal_points_only && matches!(self.support.layout().areal, ArealLayout::Empty);
        let original_coverage = if matches!(mode, NormalQueryMode::Ordinary)
            && boundary.is_none()
            && (covered || limit == Some(0.0))
        {
            self.original_linear_coverage(probe)?
        } else {
            None
        };
        if covered && (!original_linework || !WITNESS && original_coverage == Some(true)) {
            return Ok((
                Some(crate::geometry::NearestDistanceBounds::ZERO),
                DwithinOutcome::Within,
                WITNESS.then_some(NormalTargetWitness::Covered),
            ));
        }
        if limit.is_some_and(|value| value.abs().to_bits() == 0.0_f64.to_bits()) {
            match original_coverage {
                Some(true) => return Ok((None, DwithinOutcome::Within, None)),
                Some(false) => return Ok((None, DwithinOutcome::Outside, None)),
                None if !original_linework => {
                    return Ok((None, DwithinOutcome::Outside, None));
                },
                // Neither encoded coverage nor a rounded zero distance proves
                // original contact. Let complete numerical bounds refute
                // separated pairs; unresolved incidence remains unresolved.
                None => {},
            }
        }
        self.prepare()?;
        let prepared = self
            .prepared
            .get()
            .expect("selected candidates are prepared");
        let unrepresentable = prepared
            .missing_spans
            .iter()
            .any(|&(span, source)| boundary.is_none_or(|eligible| eligible(source, span)));
        let mut best = f64::INFINITY;
        let mut bounds = crate::geometry::NearestDistanceBounds::EMPTY;
        let mut found = false;
        let mut witness = None;
        let policy = crate::geometry::GeodesicNumericalPolicy::new(metric.geodesic.a);
        let allowance = absolute_error.map_or(0.0, |_| policy.evaluation_allowance(2.0));
        if unrepresentable && absolute_error.is_some() {
            bounds = crate::geometry::NearestDistanceBounds::unknown(f64::INFINITY);
            found = true;
        }
        let mut outcome = if unrepresentable {
            DwithinOutcome::Unresolved
        } else {
            DwithinOutcome::Outside
        };
        let mut angular_cutoff = normal_chord_cutoff(metric, policy, limit.unwrap_or(best));
        for candidate in prepared.candidates.nearest_neighbor_iter(ray) {
            if candidate.span_id().is_none()
                && (boundary.is_some() || matches!(mode, NormalQueryMode::SourceOutside(_)))
            {
                continue;
            }
            // On an oblate ellipsoid the meridional curvature radius is at
            // least a(1-f)^2. Surface distance therefore bounds normal-sphere
            // chord distance from below by that factor. The backend floor and
            // coordinate rounding are subtracted before pruning.
            if angular_cutoff.is_some_and(|bound| candidate.distance_2(&ray).sqrt() > bound) {
                break;
            }
            if boundary.is_some_and(|eligible| {
                !eligible(
                    Some(candidate.source),
                    candidate
                        .span_id()
                        .expect("boundary candidates are native spans"),
                )
            }) {
                continue;
            }
            if matches!(mode, NormalQueryMode::Ordinary)
                && limit.is_some_and(|limit| limit >= 0.0)
                && let Some(source) = candidate
                    .curve
                    .whole_selected_source(candidate.endpoints, candidate.eligibility)
                && (metric.frame.same_spherical_site(probe, source[0])?
                    || metric.frame.same_spherical_site(probe, source[1])?)
            {
                return Ok((None, DwithinOutcome::Within, None));
            }
            // A complete original arc needs no narrowed angular section.
            // Outside-source queries retain native-carrier positioning instead.
            if !WITNESS
                && matches!(mode, NormalQueryMode::Ordinary)
                && limit != Some(0.0)
                && let Some(radius) = metric.spherical_radius()
                && let Some(source) = candidate
                    .curve
                    .whole_selected_source(candidate.endpoints, candidate.eligibility)
            {
                let distance =
                    crate::crs::spherical_point_arc_distance(metric.frame, radius, probe, source)?;
                if let Some(limit) = limit {
                    let allowance = metric
                        .point_distance_policy(distance)
                        .evaluation_allowance(2.0);
                    let bounded = nearest_estimate_bounds(distance, distance, allowance, true);
                    if bounded.upper <= limit {
                        return Ok((Some(bounded), DwithinOutcome::Within, None));
                    }
                    if bounded.lower <= limit {
                        outcome = outcome.combine(DwithinOutcome::Unresolved);
                    }
                    continue;
                }
                best = best.min(distance);
                if absolute_error.is_some() {
                    let allowance = metric
                        .point_distance_policy(distance)
                        .evaluation_allowance(2.0);
                    bounds.include(nearest_estimate_bounds(distance, distance, allowance, true));
                    angular_cutoff = normal_chord_cutoff(metric, policy, bounds.upper);
                } else {
                    bounds.estimate = best;
                    angular_cutoff = normal_chord_cutoff(metric, policy, best);
                }
                found = true;
                continue;
            }
            let section = match match mode {
                NormalQueryMode::Ordinary => crate::crs::NormalDistanceSection::new(
                    &candidate.curve,
                    candidate.endpoints,
                    candidate.eligibility,
                    &prepared.unit_geodesic,
                ),
                NormalQueryMode::SourceOutside(_) => crate::crs::NormalDistanceSection::native(
                    &candidate.curve,
                    candidate.endpoints,
                    candidate
                        .endpoints
                        .map(|endpoint| self.support.node(endpoint.node()).1),
                    &prepared.unit_geodesic,
                ),
            } {
                Ok(section) => section,
                Err(error)
                    if (limit.is_some() || absolute_error.is_some())
                        && matches!(
                            error.kind(),
                            crate::error::ErrorKind::Geometry(
                                crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                            )
                        ) =>
                {
                    outcome = outcome.combine(DwithinOutcome::Unresolved);
                    if absolute_error.is_some() {
                        bounds.include(crate::geometry::NearestDistanceBounds::unknown(
                            f64::INFINITY,
                        ));
                        found = true;
                    }
                    continue;
                },
                Err(error) => return Err(error),
            };
            if WITNESS {
                for origin in [
                    crate::geometry::PointEdgeSampleOrigin::Start,
                    crate::geometry::PointEdgeSampleOrigin::End,
                ] {
                    if let Some((node, point)) = section.original_control(origin)
                        && metric.frame.same_spherical_site(probe, point)?
                    {
                        return Ok((
                            Some(crate::geometry::NearestDistanceBounds::ZERO),
                            DwithinOutcome::Within,
                            Some(NormalTargetWitness::OriginalPoint { node, point }),
                        ));
                    }
                }
                if matches!(mode, NormalQueryMode::Ordinary)
                    && boundary.is_none()
                    && section.original_membership(probe)? == Some(true)
                {
                    return Ok((
                        Some(crate::geometry::NearestDistanceBounds::ZERO),
                        DwithinOutcome::Within,
                        Some(NormalTargetWitness::OriginalSite { point: probe }),
                    ));
                }
            }
            if WITNESS
                && matches!(mode, NormalQueryMode::Ordinary)
                && boundary.is_none()
                && let Some((wide, next)) = candidate.equatorial_witness(&section, metric, probe)?
            {
                let distance = crate::geometry::round_nonnegative_distance(wide)?;
                if witness_improves(metric, probe, distance, &next, best, witness.as_ref())? {
                    best = distance;
                    witness = Some(next);
                }
                if absolute_error.is_some() {
                    let allowance = metric
                        .point_distance_policy(distance)
                        .evaluation_allowance(2.0);
                    bounds.include(nearest_estimate_bounds(distance, distance, allowance, true));
                } else {
                    bounds.estimate = best;
                }
                if limit.is_none() && absolute_error.is_none() {
                    angular_cutoff = normal_chord_cutoff(metric, policy, best);
                }
                found = true;
                continue;
            }
            if WITNESS
                && boundary.is_none()
                && matches!(mode, NormalQueryMode::Ordinary)
                && let Some((distance, foot)) =
                    candidate.original_spherical_foot(&section, metric, probe)?
            {
                let candidate_bounds = if absolute_error.is_some() {
                    let positioning =
                        metric.exact_normal_displacement_upper(&foot.sample.error_angle()?)?;
                    let evaluator = metric
                        .point_distance_policy(distance)
                        .evaluation_allowance(2.0);
                    Some(nearest_estimate_bounds(
                        distance,
                        distance,
                        (positioning + evaluator).next_up(),
                        true,
                    ))
                } else {
                    None
                };
                let next = NormalTargetWitness::OriginalProjection {
                    scope: candidate.geometry,
                    source: candidate.source,
                    foot: foot.into_foot(),
                };
                if witness_improves(metric, probe, distance, &next, best, witness.as_ref())? {
                    best = distance;
                    witness = Some(next);
                }
                if let Some(candidate_bounds) = candidate_bounds {
                    bounds.include(candidate_bounds);
                    angular_cutoff = normal_chord_cutoff(metric, policy, bounds.upper);
                } else {
                    bounds.estimate = best;
                    angular_cutoff = normal_chord_cutoff(metric, policy, best);
                }
                found = true;
                continue;
            }
            if WITNESS
                && boundary.is_none()
                && matches!(mode, NormalQueryMode::Ordinary)
                && let Some((wide, next)) =
                    candidate.original_endpoint_witness(&section, metric, probe)?
            {
                let distance = crate::geometry::round_nonnegative_distance(wide)?;
                if witness_improves(metric, probe, distance, &next, best, witness.as_ref())? {
                    best = distance;
                    witness = Some(next);
                }
                if absolute_error.is_some() {
                    let allowance = metric
                        .point_distance_policy(distance)
                        .evaluation_allowance(2.0);
                    bounds.include(nearest_estimate_bounds(distance, distance, allowance, true));
                    angular_cutoff = normal_chord_cutoff(metric, policy, bounds.upper);
                } else {
                    bounds.estimate = best;
                    angular_cutoff = normal_chord_cutoff(metric, policy, best);
                }
                found = true;
                continue;
            }
            let source_allowance = if WITNESS || absolute_error.is_some() || limit.is_some() {
                section.metric_position_allowance(&metric.geodesic)
            } else {
                0.0
            };
            let sampling_allowance = if WITNESS || absolute_error.is_some() {
                section.sample_displacement_bound(&metric.geodesic)?
            } else {
                0.0
            };
            let total_allowance = if absolute_error.is_some() {
                (if section.source_local_sampling() && metric.spherical_radius().is_some() {
                    0.0
                } else {
                    allowance
                } + source_allowance
                    + sampling_allowance)
                    .next_up()
            } else {
                0.0
            };
            let spherical = if limit != Some(0.0)
                && !section.source_local_sampling()
                && let Some(radius) = metric.spherical_radius()
            {
                section.spherical_section_distance::<WITNESS>(
                    radius,
                    probe,
                    ray,
                    policy.evaluation_allowance(4.0),
                )?
            } else {
                None
            };
            if let Some(section_distance) = spherical {
                let distance = section_distance.distance;
                let lower = section_distance.lower;
                if let Some(limit) = limit {
                    let source_allowance = section.metric_position_allowance(&metric.geodesic);
                    let allowance = (policy.evaluation_allowance(2.0) + source_allowance).next_up();
                    let candidate = nearest_estimate_bounds(
                        distance,
                        lower,
                        allowance,
                        source_allowance.is_finite(),
                    );
                    if candidate.upper <= limit {
                        return Ok((Some(candidate), DwithinOutcome::Within, None));
                    }
                    if candidate.lower <= limit {
                        outcome = outcome.combine(DwithinOutcome::Unresolved);
                    }
                    continue;
                }
                if WITNESS && (distance <= best || witness.is_none()) {
                    let next = section_distance
                        .witness
                        .map(|(parameter, attainment)| {
                            candidate.source_witness(
                                &section,
                                parameter,
                                &attainment,
                                source_allowance
                                    + sampling_allowance
                                    + policy.evaluation_allowance(4.0),
                            )
                        })
                        .transpose()?;
                    if let Some(next) = next
                        && match mode {
                            NormalQueryMode::Ordinary => witness_improves(
                                metric,
                                probe,
                                distance,
                                &next,
                                best,
                                witness.as_ref(),
                            )?,
                            NormalQueryMode::SourceOutside(_) => {
                                distance < best
                                    || self.source_precedes(mode, &next, witness.as_ref())?
                            },
                        }
                    {
                        witness = Some(next);
                    }
                }
                best = best.min(distance);
                if absolute_error.is_some() {
                    bounds.include(nearest_estimate_bounds(
                        distance,
                        lower,
                        total_allowance,
                        source_allowance.is_finite(),
                    ));
                    angular_cutoff = normal_chord_cutoff(metric, policy, bounds.upper);
                } else {
                    bounds.estimate = best;
                    angular_cutoff = normal_chord_cutoff(metric, policy, best);
                }
                found = true;
                continue;
            }
            if absolute_error.is_some() && !source_allowance.is_finite() {
                bounds.include(crate::geometry::NearestDistanceBounds::unknown(
                    f64::INFINITY,
                ));
                found = true;
            }
            let cutoff = if absolute_error.is_some() {
                (bounds.upper + total_allowance).next_up()
            } else if matches!(mode, NormalQueryMode::SourceOutside(_)) {
                // Source-order ties need the actual candidate even at the
                // incumbent distance; the ordinary minimum cutoff is strict.
                best.next_up()
            } else {
                best
            };
            let request = limit.map_or(
                if WITNESS && matches!(mode, NormalQueryMode::Ordinary) {
                    PointEdgeQuery::Nearest { cutoff }
                } else {
                    PointEdgeQuery::Minimum { cutoff }
                },
                |limit| PointEdgeQuery::Dwithin {
                    limit: if source_allowance > 0.0 {
                        (limit - source_allowance).next_down().max(0.0)
                    } else {
                        limit
                    },
                },
            );
            let result = if let Some(error) = absolute_error {
                if total_allowance.is_finite() {
                    // The returned interval spends the allowance on both
                    // sides; reserve that budget before refining the curve.
                    let optimizer_gap = (error - 2.0 * total_allowance).max(0.0);
                    crate::crs::point_normal_section_bounds::<WITNESS>(
                        &metric.geodesic,
                        probe,
                        &section,
                        cutoff,
                        optimizer_gap,
                        policy,
                        &mut self.scratch,
                    )?
                } else {
                    crate::crs::point_normal_section_query(
                        &metric.geodesic,
                        probe,
                        &section,
                        request,
                        policy,
                        &mut self.scratch,
                    )?
                }
            } else {
                crate::crs::point_normal_section_query(
                    &metric.geodesic,
                    probe,
                    &section,
                    request,
                    policy,
                    &mut self.scratch,
                )?
            };
            match result {
                PointEdgeQueryResult::Minimum(minimum) => {
                    if minimum.distance.is_nan() {
                        return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                            "distance",
                        ));
                    }
                    if minimum.distance < best
                        || WITNESS && (witness.is_none() || minimum.distance <= best)
                    {
                        if WITNESS {
                            let attainment =
                                section.attainment(minimum.origin, minimum.parameter)?;
                            let next = candidate.source_witness(
                                &section,
                                minimum.parameter,
                                &attainment,
                                source_allowance
                                    + sampling_allowance
                                    + policy.evaluation_allowance(4.0),
                            )?;
                            if match mode {
                                NormalQueryMode::Ordinary => witness_improves(
                                    metric,
                                    probe,
                                    minimum.distance,
                                    &next,
                                    best,
                                    witness.as_ref(),
                                )?,
                                NormalQueryMode::SourceOutside(_) => {
                                    minimum.distance < best
                                        || self.source_precedes(mode, &next, witness.as_ref())?
                                },
                            } {
                                witness = Some(next);
                            }
                        }
                        best = best.min(minimum.distance);
                        if limit.is_none() && absolute_error.is_none() {
                            angular_cutoff = normal_chord_cutoff(metric, policy, best);
                        }
                    }
                    if absolute_error.is_some() {
                        let local_allowance = if section.source_local_sampling()
                            && metric.spherical_radius().is_some()
                        {
                            (total_allowance
                                + metric
                                    .point_distance_policy(minimum.distance)
                                    .evaluation_allowance(2.0))
                            .next_up()
                        } else {
                            total_allowance
                        };
                        bounds.include(nearest_estimate_bounds(
                            minimum.distance,
                            minimum.lower_bound,
                            local_allowance,
                            source_allowance.is_finite(),
                        ));
                        angular_cutoff = normal_chord_cutoff(metric, policy, bounds.upper);
                    } else {
                        bounds.estimate = best;
                    }
                    found = true;
                },
                PointEdgeQueryResult::Contact => {
                    return Ok((None, DwithinOutcome::Within, None));
                },
                PointEdgeQueryResult::Within { .. } => {
                    if limit.is_some_and(|limit| source_allowance <= limit) {
                        return Ok((None, DwithinOutcome::Within, None));
                    }
                    outcome = outcome.combine(DwithinOutcome::Unresolved);
                },
                PointEdgeQueryResult::Unresolved { .. } => {
                    outcome = outcome.combine(DwithinOutcome::Unresolved);
                },
                PointEdgeQueryResult::Outside { lower_bound, .. } => {
                    if limit
                        .is_some_and(|limit| lower_bound <= (limit + source_allowance).next_up())
                    {
                        outcome = outcome.combine(DwithinOutcome::Unresolved);
                    }
                },
                PointEdgeQueryResult::OutsideZero { .. } => {
                    if limit != Some(0.0) || section.original_parameter(0.0)?.is_none() {
                        // Projected inverses or actual native carriers do not
                        // inherit an original-curve noncontact proof merely
                        // because their rounded position allowance is zero.
                        outcome = outcome.combine(DwithinOutcome::Unresolved);
                    }
                },
                PointEdgeQueryResult::Excluded => {},
            }
        }
        if unrepresentable && limit.is_none() && absolute_error.is_none() {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "distance",
            ));
        }
        if boundary.is_some() {
            return Ok((found.then_some(bounds), outcome, witness));
        }
        self.resolve_points(metric.frame)?;
        let mut point_minimum = if WITNESS && matches!(mode, NormalQueryMode::Ordinary) {
            witness
                .as_ref()
                .map(|witness| witness.spherical_distance(metric, probe))
                .transpose()?
                .flatten()
        } else {
            None
        };
        for candidate in self
            .prepared
            .get()
            .expect("selected candidates are prepared")
            .points
            .as_ref()
            .expect("selected points are resolved")
            .nearest_neighbor_iter(ray)
        {
            if matches!(mode, NormalQueryMode::SourceOutside(_))
                && !self.support.has_native_point(candidate.node)
            {
                continue;
            }
            if angular_cutoff.is_some_and(|bound| candidate.distance_2(&ray).sqrt() > bound) {
                break;
            }
            let point = candidate.point;
            let (distance, wide) = if let Some(radius) = metric.spherical_radius() {
                let wide =
                    crate::crs::spherical_point_distance_wide(metric.frame, radius, probe, point)?;
                let retained =
                    (WITNESS && matches!(mode, NormalQueryMode::Ordinary)).then(|| wide.clone());
                (crate::geometry::round_nonnegative_distance(wide)?, retained)
            } else {
                (metric.segment_length(probe, point), None)
            };
            if distance.is_nan() {
                return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                    if limit.is_some() {
                        "dwithin"
                    } else {
                        "distance"
                    },
                ));
            }
            let better_point = WITNESS
                && distance.total_cmp(&best).is_eq()
                && wide.as_ref().is_some_and(|wide| {
                    point_minimum
                        .as_ref()
                        .is_some_and(|previous| wide.cmp(previous).is_lt())
                });
            if distance < best
                || better_point
                || WITNESS
                    && (witness.is_none()
                        || matches!(mode, NormalQueryMode::SourceOutside(_))
                            && distance.total_cmp(&best).is_eq())
            {
                let improved = distance < best || better_point;
                if WITNESS {
                    let next = if candidate.original && matches!(mode, NormalQueryMode::Ordinary) {
                        NormalTargetWitness::OriginalPoint {
                            node: candidate.node,
                            point,
                        }
                    } else {
                        NormalTargetWitness::Point {
                            node: candidate.node,
                            point,
                        }
                    };
                    if improved || self.source_precedes(mode, &next, witness.as_ref())? {
                        point_minimum = wide;
                        witness = Some(next);
                    }
                }
                best = best.min(distance);
                if limit.is_none() && absolute_error.is_none() {
                    angular_cutoff = normal_chord_cutoff(metric, policy, best);
                }
            }
            if absolute_error.is_some() {
                bounds.include(nearest_estimate_bounds(
                    distance,
                    distance,
                    allowance,
                    candidate.original,
                ));
                angular_cutoff = normal_chord_cutoff(metric, policy, bounds.upper);
            } else {
                bounds.estimate = best;
            }
            found = true;
            if let Some(limit) = limit {
                if candidate.original
                    && if limit == 0.0 {
                        metric.frame.same_spherical_site(probe, point)?
                    } else {
                        distance <= limit
                    }
                {
                    return Ok((Some(bounds), DwithinOutcome::Within, witness));
                }
                if !candidate.original {
                    outcome = outcome.combine(DwithinOutcome::Unresolved);
                }
            }
        }
        Ok((found.then_some(bounds), outcome, witness))
    }
}

/// Bound nearest distance over the full surface from selected source sites.
pub(crate) fn selected_coverage_upper(
    search: &mut SelectedNormalSearch<'_>,
    complex: &SelectedSphericalComplex,
    metric: &crate::crs::GeodesicMetric,
) -> Result<f64> {
    let mut cover = TargetWitnessCover::new();
    for section in search.source_sections() {
        let section = section?;
        for (known, parameter) in section.known_endpoints().into_iter().zip([0.0, 1.0]) {
            if known {
                cover.include_ray(complex.site_ray(section.source_point(parameter)?)?);
            }
        }
    }
    for (point, original) in search.point_sites()? {
        if original {
            cover.include_ray(complex.site_ray(point)?);
        }
    }
    Ok(cover.upper(metric))
}

/// Add the numerical backend allowance without narrowing unknown contributors.
fn nearest_estimate_bounds(
    estimate: f64,
    lower: f64,
    allowance: f64,
    qualified: bool,
) -> crate::geometry::NearestDistanceBounds {
    if !qualified || !estimate.is_finite() || !allowance.is_finite() {
        return crate::geometry::NearestDistanceBounds::unknown(estimate);
    }
    crate::geometry::NearestDistanceBounds {
        estimate,
        lower: (lower.min(estimate) - allowance)
            .max(0.0)
            .next_down()
            .max(0.0),
        upper: (estimate + allowance).next_up(),
    }
}

/// Conservative angular radius for a physical-distance cutoff.
fn normal_chord_cutoff(
    metric: &crate::crs::GeodesicMetric,
    policy: crate::geometry::GeodesicNumericalPolicy,
    cutoff: f64,
) -> Option<f64> {
    if metric.geodesic.f < 0.0 || !cutoff.is_finite() {
        return None;
    }
    let one_minus_f = 1.0 - metric.geodesic.f;
    // A published cutoff can represent a rounded-down physical distance,
    // especially at subnormal radii. Widen it before converting to angle.
    Some(
        ((cutoff.next_up() + policy.backend_floor())
            / metric.geodesic.a
            / one_minus_f
            / one_minus_f
            + 128.0 * f64::EPSILON)
            .next_up(),
    )
}

/// Resolve known endpoint images once per selected node, including high-valence nodes.
fn selected_known_normal_endpoints(
    complex: &SelectedSphericalSupport<'_>,
) -> Result<crate::collections::HashMap<(usize, u32), Option<f64>>> {
    selected_known_normal_endpoints_at_nodes(complex, complex.spans().flat_map(|span| span.nodes()))
}

/// Original and conditioning positions at caller-selected same-owner nodes.
///
/// Coverage interfaces can be interior to union selection, so their nodes need
/// not occur in `complex.spans()`. Node identities still belong to this support's
/// external construction. The returned map preserves original endpoint
/// precedence and records coalesced original endpoints as unresolved.
pub(in crate::geometry) fn selected_known_normal_endpoints_at_nodes(
    complex: &SelectedSphericalSupport<'_>,
    nodes: impl Iterator<Item = u32>,
) -> Result<crate::collections::HashMap<(usize, u32), Option<f64>>> {
    let mut known = crate::collections::try_hash_map()?;
    let mut seen = crate::collections::try_hash_set()?;
    let mut scratch = Vec::new();
    let mut inspect = |node: u32| {
        if !seen.insert(node) {
            return;
        }
        for binding in complex.node_bindings(node, &mut scratch) {
            let root = binding.root();
            let Some(original) = complex.original_images(root) else {
                continue;
            };
            if original[0] == original[1] {
                known.insert((root.index(), node), None);
                continue;
            }
            let images = binding.input_images();
            let parameter = if node == original[0] {
                Some(0.0)
            } else if node == original[1] {
                Some(1.0)
            } else if (images[1] == node && images[0] == original[0])
                || (images[0] == node && images[1] == original[1])
            {
                Some(0.5)
            } else {
                None
            };
            if let Some(parameter) = parameter {
                known.entry((root.index(), node)).or_insert(Some(parameter));
            }
        }
    };
    for node in nodes {
        inspect(node);
    }
    Ok(known)
}

/// Preserve original and conditioning endpoint images before projecting a node.
///
/// `source` is an original edge ordinal, never a construction-fragment ID.
/// `node` and `known` belong to this support's external construction; unknown
/// inverses stay Projected even when their numerical estimate is zero or one.
pub(in crate::geometry) fn selected_normal_endpoint(
    complex: &SelectedSphericalSupport<'_>,
    source: usize,
    node: u32,
    known: &crate::collections::HashMap<(usize, u32), Option<f64>>,
) -> Result<crate::crs::NormalSectionEndpoint> {
    if let Some(&parameter) = known.get(&(source, node)) {
        let Some(parameter) = parameter else {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "distance",
            ));
        };
        Ok(crate::crs::NormalSectionEndpoint::Known { node, parameter })
    } else {
        Ok(crate::crs::NormalSectionEndpoint::Projected {
            node,
            ray: complex.node(node).1,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Shape;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn native_span_filters_do_not_admit_collapsed_original_intervals() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let line = crate::io::parse_wkt("LINESTRING(0 0,1e-322 0,1 0)").unwrap();
        let complex = SelectedSphericalComplex::build(&line, frame).unwrap();
        let search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let all = search
            .source_sections()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let spans = search
            .source_sections_where(|_| true)
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(all.len(), spans.len() + 1);
        assert_eq!(search.source_sections_where(|_| false).count(), 0);
        assert!(all.iter().any(|section| {
            let [a, b] = section
                .source_endpoints()
                .expect("selected source sections retain endpoint metadata")
                .map(crate::crs::NormalSectionEndpoint::node);
            a == b && !section.exact_angular_extent().is_zero()
        }));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn point_only_zero_threshold_uses_original_native_sites() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let points = crate::io::parse_wkt("MULTIPOINT ((0 0))").unwrap();
        let complex = SelectedSphericalComplex::build(&points, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert_eq!(
            search
                .search(Point::new_raw_xy(0.0, 1e-322), Some(0.0))
                .unwrap()
                .1,
            DwithinOutcome::Outside
        );
        assert_eq!(
            search
                .search(Point::new_raw_xy(360.0, 0.0), Some(0.0))
                .unwrap()
                .1,
            DwithinOutcome::Within
        );

        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!()
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1e308).unwrap(),
        ));
        let large_metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let mut large = SelectedNormalSearch::new(complex.support_view(), &large_metric).unwrap();
        let probe = Point::new_raw_xy(0.0, 1e-322);
        assert!(large.search(probe, None).unwrap().0.unwrap() > 0.0);
        assert_eq!(
            large.search(probe, Some(1e-17)).unwrap().1,
            DwithinOutcome::Outside
        );

        let points = crate::io::parse_wkt("MULTIPOINT ((0 0), (0 1e-322))").unwrap();
        let complex = SelectedSphericalComplex::build(&points, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert_eq!(
            search.search(probe, Some(0.0)).unwrap().1,
            DwithinOutcome::Within
        );
        search
            .search(Point::new_raw_xy(0.0, 91.0), Some(0.0))
            .unwrap_err();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn line_zero_threshold_distinguishes_collapsed_probe_ray() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let line = crate::io::parse_wkt("LINESTRING (0 0, 1 0)").unwrap();
        let complex = SelectedSphericalComplex::build(&line, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert_eq!(
            search
                .search(Point::new_raw_xy(0.0, 1e-322), Some(0.0))
                .unwrap()
                .1,
            DwithinOutcome::Outside
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn nonaxis_original_chord_is_not_zero_contact_at_a_collapsed_native_site() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let line = crate::io::parse_wkt("LINESTRING(0 0,1e-322 1e-322)").unwrap();
        let complex = SelectedSphericalComplex::build(&line, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        assert_eq!(
            search
                .search(Point::new_raw_xy(5e-323, 5e-323), Some(0.0))
                .unwrap()
                .1,
            DwithinOutcome::Outside
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn zero_threshold_uses_positive_bounds_when_original_incidence_is_unknown() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let line = crate::io::parse_wkt("LINESTRING(0 0,10 10)").unwrap();
        let complex = SelectedSphericalComplex::build(&line, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let probe = Point::new_raw_xy(5.0, 5.1);
        assert!(matches!(
            crate::geographic::NormalArc::axis_position(
                frame,
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 10.0)],
                probe,
            )
            .unwrap(),
            crate::geographic::NormalAxisPosition::Unsupported
        ));
        assert_eq!(
            search.search(probe, Some(0.0)).unwrap().1,
            DwithinOutcome::Outside
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn selected_boundary_distance_does_not_collapse_interior_to_zero() {
        use crate::geometry::space::DirectedRegionAdmission;

        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let polygon =
            crate::io::parse_wkt("POLYGON ((-10 -10, 10 -10, 10 10, -10 10, -10 -10))").unwrap();
        let polygon = DirectedRegionAdmission::default()
            .admit(&polygon)
            .expect("the planar fixture needs directed spherical sides");
        let complex = SelectedSphericalComplex::build(&polygon, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let center = Point::new_raw_xy(0.0, 0.0);
        assert_eq!(search.search(center, None).unwrap().0, Some(0.0));
        let ordinary = search
            .boundary_search_bounds_where(center, None, &|_| true)
            .unwrap();
        assert_eq!(ordinary.lower, 0.0);
        assert!(ordinary.upper.is_infinite());
        let boundary = search
            .boundary_search_bounds_where(center, Some(1e-5), &|_| true)
            .unwrap();
        let expected = std::f64::consts::PI / 18.0;
        assert!((ordinary.estimate - expected).abs() < 1e-5);
        assert!(boundary.lower <= expected && boundary.upper >= expected);
        assert!((boundary.estimate - expected).abs() < 1e-5);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn borrowed_support_keeps_known_images_scoped_to_their_original_root() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("MULTILINESTRING((-10 0,20 0),(0 0,0 10))").unwrap();
        let complex = SelectedSphericalComplex::build(&shape, frame).unwrap();
        let view = complex.support_view();
        let known = selected_known_normal_endpoints(&view).unwrap();
        let node = view.original_images(RootId::from_index(1)).unwrap()[0];
        // This is root 1's stored endpoint but only a noded interior location
        // on root 0. Shared XY/node identity cannot qualify root 0's inverse.
        assert!(matches!(
            selected_normal_endpoint(&view, 1, node, &known).unwrap(),
            crate::crs::NormalSectionEndpoint::Known { parameter, .. } if parameter == 0.0
        ));
        assert!(matches!(
            selected_normal_endpoint(&view, 0, node, &known).unwrap(),
            crate::crs::NormalSectionEndpoint::Projected { .. }
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn interface_nodes_keep_original_parameters_inside_a_boundary_free_union() {
        use crate::geometry::topology::SphericalCoverage;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{Polygon, TopologyDomain};
        let frame = GeographicFrame::crs84();
        let Shape::Polygon(raw) = crate::io::parse_wkt("POLYGON((0 0,90 0,0 90,0 0))").unwrap()
        else {
            panic!("polygonal control")
        };
        let rows = [SurfaceSide::Left, SurfaceSide::Right].map(|side| {
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(raw.shell().unwrap().clone(), side),
                Vec::new(),
            ))
        });
        let coverage = SphericalCoverage::build(&rows, TopologyDomain::Spherical(frame)).unwrap();
        assert!(coverage.is_valid());
        let union = coverage.union_support();
        assert!(union.spans().next().is_none());
        let images = union.original_images(RootId::from_index(0)).unwrap();
        let known = selected_known_normal_endpoints_at_nodes(&union, images.into_iter()).unwrap();
        for (node, expected) in images.into_iter().zip([0.0, 1.0]) {
            assert!(matches!(
                selected_normal_endpoint(&union, 0, node, &known).unwrap(),
                crate::crs::NormalSectionEndpoint::Known { parameter, .. }
                    if crate::geometry::same_topological_coordinate(parameter, expected)
            ));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn selected_support_reuses_one_search_for_membership_distance_and_threshold() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let line = crate::io::parse_wkt("LINESTRING (-45 0, 45 0)").unwrap();
        let complex = SelectedSphericalComplex::build(&line, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let on_line = Point::new_raw_xy(0.0, 0.0);
        let probe = Point::new_raw_xy(0.0, 30.0);

        assert_eq!(search.search(on_line, None).unwrap().0, Some(0.0));
        let expected = std::f64::consts::PI / 6.0;
        let distance = search.search(probe, None).unwrap().0.unwrap();
        assert!((distance - expected).abs() < 1e-8);
        let bounds = search.search_bounds(probe, 1e-5).unwrap();
        assert!(bounds.lower <= expected && bounds.upper >= expected);
        assert!(bounds.upper.is_finite());
        let sections = search
            .source_sections()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert!(!sections.is_empty());
        assert!(
            sections
                .iter()
                .all(|section| section.angular_extent() > 0.0)
        );
        drop(sections);
        assert_eq!(
            search.search(probe, Some(expected + 0.01)).unwrap().1,
            DwithinOutcome::Within
        );
        assert_eq!(
            point_selected_normal_dwithin(probe, &complex, &metric, expected - 0.01).unwrap(),
            DwithinOutcome::Outside
        );
        assert!(
            (point_selected_normal_distance(probe, &complex, &metric)
                .unwrap()
                .unwrap()
                - expected)
                .abs()
                < 1e-8
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn excluded_missing_span_does_not_poison_a_boundary_subset() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model)
            .unwrap()
            .unit_surface();
        let shape = crate::io::parse_wkt("MULTILINESTRING ((-1 0,1 0),(-1 10,1 10))").unwrap();
        let complex = crate::geometry::SelectedSphericalComplex::build(&shape, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let excluded = search
            .source_sections_where(|_| true)
            .map(|section| section.unwrap())
            .filter(|section| section.root.index() == 0)
            .map(|section| section.span)
            .collect::<Vec<_>>();
        assert!(!excluded.is_empty());
        let eligible = |span| !excluded.contains(&span);
        let probe = Point::new_raw_xy(0.0, 11.0);
        let reference = search
            .boundary_search_bounds_where(probe, Some(1e-7), &eligible)
            .unwrap();
        assert!(reference.lower > 0.0);
        // Model a native selected span for which preparation could not retain
        // an original root. No production setter or alternate query is needed.
        search
            .prepared
            .get_mut()
            .unwrap()
            .missing_spans
            .extend(excluded.iter().copied().map(|span| (span, None)));
        let filtered = search
            .boundary_search_bounds_where(probe, Some(1e-7), &eligible)
            .unwrap();
        assert!(filtered.lower > 0.0);
        assert!(filtered.upper.is_finite());
        assert!((filtered.estimate - reference.estimate).abs() < 1e-7);
        let unfiltered = search
            .boundary_search_bounds_where(probe, Some(1e-7), &|_| true)
            .unwrap();
        assert_eq!(unfiltered.lower, 0.0);
        // A root-specific rule cannot prove an unknown root ineligible.
        let Err(error) = search.feature_boundary_witness(probe, &|_, _| false) else {
            panic!("unknown original root must remain unresolved")
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
            )
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn selected_full_and_empty_support_keep_their_distance_sentinels() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        let empty = Shape::empty_point();
        let full = SelectedSphericalComplex::build(&full, frame).unwrap();
        let empty = SelectedSphericalComplex::build(&empty, frame).unwrap();
        let probe = Point::new_raw_xy(30.0, 20.0);
        let mut full_search = SelectedNormalSearch::new(full.support_view(), &metric).unwrap();
        assert_eq!(full_search.search(probe, None).unwrap().0, Some(0.0));
        assert!(full_search.prepared.get().is_none());
        let bounds = full_search.search_bounds(probe, 0.0).unwrap();
        assert_eq!(
            (bounds.estimate, bounds.lower, bounds.upper),
            (0.0, 0.0, 0.0)
        );
        let mut empty_search = SelectedNormalSearch::new(empty.support_view(), &metric).unwrap();
        let bounds = empty_search.search_bounds(probe, 1.0).unwrap();
        assert!(
            bounds.estimate.is_infinite()
                && bounds.lower.is_infinite()
                && bounds.upper.is_infinite()
        );
        assert_eq!(
            point_selected_normal_distance(probe, &empty, &metric).unwrap(),
            None
        );
        assert_eq!(
            point_selected_normal_dwithin(probe, &empty, &metric, 1.0).unwrap(),
            DwithinOutcome::Outside
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn original_spherical_foot_bounds_keep_the_local_probe_scale() {
        let frame = GeographicFrame::crs84();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1e308).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 0,4 4)").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let tiny = f64::from_bits(1);
        let sample = search
            .search_witness(Point::new_raw_xy(tiny, 0.0), Some(0.0))
            .unwrap();
        let cosine = 4.0_f64.to_radians().cos();
        let expected = (tiny * 1e308).to_radians() / (1.0 + cosine * cosine).sqrt();
        approx::assert_relative_eq!(
            sample.bounds.estimate,
            expected,
            epsilon = 0.0,
            max_relative = 1e-12
        );
        assert!(sample.bounds.lower <= expected && sample.bounds.upper >= expected);
        assert!(sample.bounds.upper < 1e-14);
        assert!(matches!(
            sample.witness,
            Some(NormalTargetWitness::OriginalProjection { .. })
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn isolated_support_points_preserve_original_source_records() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let points = crate::io::parse_wkt("MULTIPOINT ((12.5 20), (40 30))").unwrap();
        let complex = SelectedSphericalComplex::build(&points, frame).unwrap();
        let mut search = SelectedNormalSearch::new(complex.support_view(), &metric).unwrap();
        let actual = search.point_sites().unwrap();
        assert!(actual.iter().any(|(point, original)| {
            *original
                && point.x.to_bits() == 12.5_f64.to_bits()
                && point.y.to_bits() == 20.0_f64.to_bits()
        }));
        assert!(actual.iter().any(|(point, original)| {
            *original
                && point.x.to_bits() == 40.0_f64.to_bits()
                && point.y.to_bits() == 30.0_f64.to_bits()
        }));
        let bounds = search
            .search_bounds(Point::new_raw_xy(12.5, 21.0), 0.01)
            .unwrap();
        assert!(bounds.lower <= bounds.estimate && bounds.estimate <= bounds.upper);
        assert!(bounds.upper.is_finite());
    }
}
