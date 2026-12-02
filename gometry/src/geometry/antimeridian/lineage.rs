use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, RetainedChartDisplacement};
#[cfg(test)]
use crate::geometry::Point;
use crate::geometry::ordinates::{
    NodeOrdinates, RequestRowInput, RootCatalog, RootEvaluationContext, RootEvaluationStates,
    RootId, RootRange, RootRequest, RootSourceData, SourceArcMetricAccess,
};
use crate::geometry::publication::ChartRestriction;
use crate::geometry::sources::SourceCatalog;
#[cfg(test)]
use crate::geometry::sources::SourcePathKind;
use crate::geometry::tessellation::exact::ExactRational;
use crate::geometry::topology::TraceParameter;
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, MultiMember, Polygon, Shape,
};
use crate::work::{Unmetered, Work};

struct SplitEdgeRoot {
    member: MemberId,
    source_edge: usize,
    longitude: RetainedChartDisplacement,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct MemberId(u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct EventId(u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct EdgeUseId(u32);

pub(super) struct SplitEvent {
    pub(super) member: MemberId,
    pub(super) roots: Vec<RootRange>,
}

pub(super) struct SplitEdgeUse {
    pub(super) member: MemberId,
    pub(super) roots: Vec<RootRange>,
    pub(super) restriction: Option<ChartRestriction>,
}

pub(super) struct LineageCatalog {
    frame: GeographicFrame,
    sources: SourceCatalog,
    roots: Vec<SplitEdgeRoot>,
    next_source_edge: usize,
    evaluation_states: RootEvaluationStates,
    next_member: u32,
    events: Vec<SplitEvent>,
    edge_uses: Vec<SplitEdgeUse>,
}

pub(super) struct LineageRootCatalog<'a> {
    frame: GeographicFrame,
    roots: &'a [SplitEdgeRoot],
    sources: &'a SourceCatalog,
}

impl RootCatalog for LineageRootCatalog<'_> {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        let edge = self.roots.get(root.index())?;
        let source_root = RootId::from_index(u32::try_from(edge.source_edge).ok()?);
        let Some(RootSourceData::ChartEdge { points, .. }) =
            RootCatalog::source_root(self.sources, source_root)
        else {
            return None;
        };
        Some(RootSourceData::ChartEdge {
            frame: &self.frame,
            points,
            longitude: Some(edge.longitude),
        })
    }

    fn source_record(&self, root: RootId) -> usize {
        let ordinal = root.index();
        self.roots.get(ordinal).map_or(ordinal, |edge| {
            let source = RootId::from_index(
                u32::try_from(edge.source_edge).expect("source root ordinal fits RootId"),
            );
            RootCatalog::source_record(self.sources, source)
        })
    }

    fn source_edge(&self, root: RootId) -> usize {
        let ordinal = root.index();
        self.roots
            .get(ordinal)
            .map_or(ordinal, |edge| edge.source_edge)
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        let endpoint = usize::from(end);
        self.roots.get(root.index()).map_or(endpoint, |edge| {
            let source = RootId::from_index(
                u32::try_from(edge.source_edge).expect("source root ordinal fits RootId"),
            );
            RootCatalog::source_vertex(self.sources, source, end)
        })
    }

    fn source_weight(&self, record: usize) -> Option<&crate::geometry::ExactDyadic> {
        RootCatalog::source_weight(self.sources, record)
    }
}

impl LineageCatalog {
    #[cfg(test)]
    pub(super) fn new(frame: GeographicFrame) -> Self {
        Self::with_sources(
            frame,
            SourceCatalog::empty(crate::geometry::TopologyDomain::Chart(frame), 1),
        )
    }

    pub(super) fn with_sources(frame: GeographicFrame, sources: SourceCatalog) -> Self {
        Self {
            frame,
            sources,
            roots: Vec::new(),
            next_source_edge: 0,
            evaluation_states: RootEvaluationStates::default(),
            next_member: 0,
            events: Vec::new(),
            edge_uses: Vec::new(),
        }
    }

    /// Borrow the fixed original records without permitting replacement after
    /// roots and events have acquired identities in this catalog.
    pub(super) const fn sources(&self) -> &SourceCatalog {
        &self.sources
    }

    pub(super) fn reset_graph(&mut self) {
        self.roots.clear();
        self.next_source_edge = 0;
        self.evaluation_states = RootEvaluationStates::default();
        self.next_member = 0;
        self.events.clear();
        self.edge_uses.clear();
    }

    pub(super) fn next_source_edge(&mut self) -> Result<usize> {
        let source = self.next_source_edge;
        if source >= self.sources.edge_count() {
            return Err(GeometryErrorKind::Invalid(
                "split lineage exhausted its captured source edges".into(),
            )
            .into());
        }
        u32::try_from(source).map_err(|_| ResourceError::SizeOverflow)?;
        self.next_source_edge = source.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        Ok(source)
    }

    #[cfg(test)]
    pub(super) fn register_source_path(
        &mut self,
        coordinates: &crate::geometry::CoordSeq,
        kind: SourcePathKind,
        weight: Option<&crate::geometry::ExactDyadic>,
    ) -> Result<usize> {
        let first = self.sources.edge_count();
        self.sources.append_path(coordinates, kind, weight)?;
        Ok(first)
    }

    fn member_of_root(&self, root: RootId) -> Result<MemberId> {
        self.roots
            .get(root.index())
            .map(|edge| edge.member)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("split lineage references an unknown source root".into())
                    .into()
            })
    }

    pub(super) fn member(&mut self) -> Result<MemberId> {
        let member = MemberId(self.next_member);
        self.next_member = self
            .next_member
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        Ok(member)
    }

    pub(super) fn edge_root(
        &mut self,
        member: MemberId,
        source_edge: usize,
        longitude: RetainedChartDisplacement,
    ) -> Result<RootId> {
        let source_edge_id = RootId::from_index(
            u32::try_from(source_edge).map_err(|_| ResourceError::SizeOverflow)?,
        );
        if !matches!(
            RootCatalog::source_root(&self.sources, source_edge_id),
            Some(RootSourceData::ChartEdge { .. })
        ) {
            return Err(GeometryErrorKind::Invalid(
                "split lineage source edge is outside the source catalog".into(),
            )
            .into());
        }
        let index = u32::try_from(self.roots.len()).map_err(|_| ResourceError::SizeOverflow)?;
        self.roots.push(SplitEdgeRoot {
            member,
            source_edge,
            longitude,
        });
        Ok(RootId::from_index(index))
    }

    pub(super) fn resolve_root<M: ChartMetric>(
        &mut self,
        root: RootId,
        parameter: &ExactRational,
        axes: CoordinateAxes,
        metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    ) -> Result<NodeOrdinates> {
        if !axes.has_z() && !axes.has_m() {
            return Ok(NodeOrdinates::default());
        }
        let mut work = Unmetered;
        let request =
            RootRequest::new_with_work(root, parameter.try_clone_with_work(&mut work)?, &mut work)?;
        self.resolve_requests(vec![request], axes, metric_access, &mut work)
    }

    pub(super) fn resolve_vertex_ordinates<M: ChartMetric>(
        &mut self,
        events: &[EventId],
        axes: CoordinateAxes,
        metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
    ) -> Result<NodeOrdinates> {
        if !axes.has_z() && !axes.has_m() {
            return Ok(NodeOrdinates::default());
        }
        let mut work = Unmetered;
        let request_count = events.iter().try_fold(0_usize, |count, &event| {
            count
                .checked_add(self.event_uses(event).len())
                .ok_or(ResourceError::SizeOverflow)
        })?;
        let mut requests = Vec::with_capacity(request_count);
        for &event in events {
            for range in self.event_uses(event) {
                requests.push(
                    range
                        .request_at_with_work(range.producer_start(), &mut work)?
                        .expect("event source range contains its producer start"),
                );
            }
        }
        self.resolve_requests(requests, axes, metric_access, &mut work)
    }

    fn resolve_requests<M: ChartMetric>(
        &mut self,
        requests: Vec<RootRequest>,
        axes: CoordinateAxes,
        metric_access: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut impl Work,
    ) -> Result<NodeOrdinates> {
        let rows = [RequestRowInput { axes, requests }];
        let roots = LineageRootCatalog {
            frame: self.frame,
            roots: &self.roots,
            sources: &self.sources,
        };
        let mut context =
            RootEvaluationContext::new(&roots, metric_access, &mut self.evaluation_states);
        context
            .resolve_rows(&rows, work)?
            .into_iter()
            .next()
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("split source request row was not resolved".into())
                    .into()
            })
    }

    pub(super) fn event(&mut self, member: MemberId, roots: Vec<RootRange>) -> Result<EventId> {
        for range in &roots {
            if self.member_of_root(range.root())? != member {
                return Err(GeometryErrorKind::Invalid(
                    "split event borrows a root from a different member".into(),
                )
                .into());
            }
        }
        let id =
            EventId(u32::try_from(self.events.len()).map_err(|_| ResourceError::SizeOverflow)?);
        self.events.push(SplitEvent { member, roots });
        Ok(id)
    }

    pub(super) fn push_edge_use(
        &mut self,
        member: MemberId,
        roots: Vec<RootRange>,
        restriction: Option<ChartRestriction>,
    ) -> Result<EdgeUseId> {
        for range in &roots {
            if self.member_of_root(range.root())? != member {
                return Err(GeometryErrorKind::Invalid(
                    "split edge borrows a root from a different member".into(),
                )
                .into());
            }
        }
        let id = EdgeUseId(
            u32::try_from(self.edge_uses.len()).map_err(|_| ResourceError::SizeOverflow)?,
        );
        self.edge_uses.push(SplitEdgeUse {
            member,
            roots,
            restriction,
        });
        Ok(id)
    }

    pub(super) fn event_uses(&self, event: EventId) -> &[RootRange] {
        &self
            .events
            .get(event.0 as usize)
            .expect("split event IDs come from this catalog")
            .roots
    }

    pub(super) fn event_member(&self, event: EventId) -> MemberId {
        self.events
            .get(event.0 as usize)
            .expect("split event IDs come from this catalog")
            .member
    }

    pub(super) fn vertex_roots(
        &self,
        events: &[EventId],
        work: &mut impl Work,
    ) -> Result<Vec<RootRange>> {
        let mut roots: Vec<RootRange> = Vec::new();
        for &event in events {
            for range in self.event_uses(event) {
                let mut found = false;
                for existing in &roots {
                    if existing.try_eq_with_work(range, work)? {
                        found = true;
                        break;
                    }
                }
                if !found {
                    roots.push(range.try_clone_with_work(work)?);
                }
            }
        }
        Ok(roots)
    }

    pub(super) fn combine_events(
        &mut self,
        member: MemberId,
        events: &[EventId],
    ) -> Result<EventId> {
        if events
            .iter()
            .any(|&event| self.event_member(event) != member)
        {
            return Err(GeometryErrorKind::Invalid(
                "combined split events belong to different members".into(),
            )
            .into());
        }
        let mut work = Unmetered;
        let roots = self.vertex_roots(events, &mut work)?;
        self.event(member, roots)
    }

    pub(super) fn edge_use_at(&self, edge: EdgeUseId) -> &SplitEdgeUse {
        self.edge_uses
            .get(edge.0 as usize)
            .expect("split edge-use IDs come from this catalog")
    }

    pub(super) fn event_from_edge_parameters<'a>(
        &mut self,
        member: MemberId,
        uses: impl IntoIterator<Item = (EdgeUseId, &'a ExactRational)>,
    ) -> Result<EventId> {
        self.event_from_edge_samples(
            member,
            uses.into_iter()
                .map(|(edge, parameter)| (edge, TraceParameter::Retained(parameter))),
        )
    }

    /// Bind an event from exact producer locations without erasing projection tags.
    pub(super) fn event_from_edge_samples<'a>(
        &mut self,
        member: MemberId,
        uses: impl IntoIterator<Item = (EdgeUseId, TraceParameter<&'a ExactRational>)>,
    ) -> Result<EventId> {
        let mut work = Unmetered;
        let mut roots: Vec<RootRange> = Vec::new();
        for (edge, parameter) in uses {
            let source = self.edge_use_at(edge);
            if source.member != member {
                return Err(GeometryErrorKind::Invalid(
                    "split event uses an edge from a different member".into(),
                )
                .into());
            }
            for range in &source.roots {
                let Some(request) = parameter.request_at(range, &mut work)? else {
                    continue;
                };
                let candidate = request.point_range_with_work(ExactRational::zero(), &mut work)?;
                let mut found = false;
                for existing in &roots {
                    if existing.try_eq_with_work(&candidate, &mut work)? {
                        found = true;
                        break;
                    }
                }
                if !found {
                    roots.push(candidate);
                }
            }
        }
        self.event(member, roots)
    }

    pub(super) fn reverse_sequence(
        &mut self,
        lineage: &LineageSequence,
    ) -> Result<LineageSequence> {
        if lineage.edges.len() != lineage.vertices.len().saturating_sub(1) {
            return Err(GeometryErrorKind::Invalid(
                "split sequence coordinates and edge lineage disagree".into(),
            )
            .into());
        }
        let one = ExactRational::one();
        let zero = ExactRational::zero();
        let mut edges = Vec::with_capacity(lineage.edges.len());
        for &edge in lineage.edges.iter().rev() {
            edges.push(self.compose_edge_uses(lineage.member, [(edge, &one, &zero)], None)?);
        }
        Ok(LineageSequence {
            member: lineage.member,
            vertices: lineage.vertices.iter().rev().cloned().collect(),
            edges,
        })
    }

    pub(super) fn compose_edge_uses<'a>(
        &mut self,
        member: MemberId,
        source_uses: impl IntoIterator<Item = (EdgeUseId, &'a ExactRational, &'a ExactRational)>,
        restriction: Option<ChartRestriction>,
    ) -> Result<EdgeUseId> {
        self.compose_sampled_edge_uses(
            member,
            source_uses.into_iter().map(|(edge, start, end)| {
                (
                    edge,
                    TraceParameter::Retained(start),
                    TraceParameter::Retained(end),
                )
            }),
            restriction,
        )
    }

    /// Preserve exact local projection meaning through inherited source intervals.
    pub(super) fn compose_sampled_edge_uses<'a>(
        &mut self,
        member: MemberId,
        source_uses: impl IntoIterator<
            Item = (
                EdgeUseId,
                TraceParameter<&'a ExactRational>,
                TraceParameter<&'a ExactRational>,
            ),
        >,
        mut restriction: Option<ChartRestriction>,
    ) -> Result<EdgeUseId> {
        let mut work = Unmetered;
        let mut roots: Vec<RootRange> = Vec::new();
        for (edge, local_start, local_end) in source_uses {
            let source = self.edge_use_at(edge);
            if source.member != member {
                return Err(GeometryErrorKind::Invalid(
                    "split edge use belongs to a different member".into(),
                )
                .into());
            }
            if let Some(inherited) = source.restriction {
                if restriction.is_some_and(|current| current != inherited) {
                    return Err(GeometryErrorKind::Invalid(
                        "split edge composition combines incompatible chart restrictions".into(),
                    )
                    .into());
                }
                restriction = Some(inherited);
            }
            for range in &source.roots {
                let start = roots.len();
                local_start.append_composed(&local_end, range, &mut roots, &mut work)?;
                let mut index = start;
                while let Some(incoming) = roots.get(index) {
                    let (earlier, _) = roots.split_at(index);
                    let mut found = false;
                    for existing in earlier {
                        if existing.try_eq_with_work(incoming, &mut work)? {
                            found = true;
                            break;
                        }
                    }
                    if found {
                        roots.remove(index);
                    } else {
                        index = index.wrapping_add(1);
                    }
                }
            }
        }
        self.push_edge_use(member, roots, restriction)
    }

    pub(super) fn identity_shape(&mut self, shape: &Shape) -> Result<ShapeLineage> {
        let sequence = |catalog: &mut Self,
                        member: MemberId,
                        coordinate_count: usize|
         -> Result<LineageSequence> {
            let edge_count = coordinate_count.saturating_sub(1);
            let mut edges = Vec::with_capacity(edge_count);
            for _ in 0..edge_count {
                edges.push(catalog.push_edge_use(member, Vec::new(), None)?);
            }
            Ok(LineageSequence {
                member,
                vertices: vec![Vec::new(); coordinate_count],
                edges,
            })
        };

        match shape {
            Shape::Point(_) => Ok(ShapeLineage::Point),
            Shape::MultiPoint(_) => Ok(ShapeLineage::MultiPoint),
            Shape::LineString(line) => {
                let member = self.member()?;
                Ok(ShapeLineage::LineString(sequence(
                    self,
                    member,
                    line.len(),
                )?))
            },
            Shape::MultiLineString(lines) => {
                let mut members = Vec::with_capacity(lines.member_count());
                for value in lines.members_with_values() {
                    members.push(match value {
                        MultiMember::Empty => None,
                        MultiMember::Value(line) => {
                            let member = self.member()?;
                            Some(sequence(self, member, line.len())?)
                        },
                    });
                }
                Ok(ShapeLineage::MultiLineString { members })
            },
            Shape::Polygon(polygon) => {
                let member = self.member()?;
                let mut rings = Vec::with_capacity(polygon.rings().len());
                for ring in polygon.rings() {
                    rings.push(sequence(self, member, ring.coords().len())?);
                }
                Ok(ShapeLineage::Polygon(LineagePolygon { rings }))
            },
            Shape::MultiPolygon(polygons) => {
                let mut members = Vec::with_capacity(polygons.member_count());
                for value in polygons.members_with_values() {
                    members.push(match value {
                        MultiMember::Empty => None,
                        MultiMember::Value(polygon) => {
                            let member = self.member()?;
                            let mut rings = Vec::with_capacity(polygon.rings().len());
                            for ring in polygon.rings() {
                                rings.push(sequence(self, member, ring.coords().len())?);
                            }
                            Some(LineagePolygon { rings })
                        },
                    });
                }
                Ok(ShapeLineage::MultiPolygon { members })
            },
            Shape::GeometryCollection(collection) => {
                let mut members = Vec::with_capacity(collection.len());
                for member in collection {
                    members.push(self.identity_shape(member)?);
                }
                Ok(ShapeLineage::GeometryCollection(members))
            },
            Shape::Empty(..) => Ok(ShapeLineage::Empty),
            crate::geometry::Shape::Extended(extended) => {
                Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ))
            },
        }
    }
}

#[derive(Clone)]
pub(super) struct LineageSequence {
    pub(super) member: MemberId,
    pub(super) vertices: Vec<Vec<EventId>>,
    pub(super) edges: Vec<EdgeUseId>,
}

/// Coordinate provenance in stored ring order; Full has no ring records.
#[derive(Clone)]
pub(super) struct LineagePolygon {
    pub(super) rings: Vec<LineageSequence>,
}

impl LineagePolygon {
    /// Combine a stored shell and its holes without changing their order.
    pub(super) fn new(shell: LineageSequence, holes: Vec<LineageSequence>) -> Self {
        let mut rings = Vec::with_capacity(holes.len().wrapping_add(1));
        rings.push(shell);
        rings.extend(holes);
        Self { rings }
    }

    /// Exterior coordinate provenance, absent for Full.
    pub(super) fn shell(&self) -> Option<&LineageSequence> {
        self.rings.first()
    }

    /// Hole coordinate provenance, absent for Full.
    pub(super) fn holes(&self) -> &[LineageSequence] {
        self.rings.get(1..).unwrap_or_default()
    }
}

pub(super) struct PolygonWithLineage {
    pub(super) polygon: Polygon,
    pub(super) lineage: LineagePolygon,
}

#[derive(Clone)]
pub(super) enum ShapeLineage {
    Point,
    MultiPoint,
    LineString(LineageSequence),
    MultiLineString {
        members: Vec<Option<LineageSequence>>,
    },
    Polygon(LineagePolygon),
    MultiPolygon {
        members: Vec<Option<LineagePolygon>>,
    },
    GeometryCollection(Vec<Self>),
    Empty,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::ChartPole;
    use crate::geometry::ordinates::{
        reset_root_range_mapping_counts, reset_root_work_counters, root_request_table_builds,
        root_work_counters,
    };
    use crate::geometry::{CoordSeq, MOrdinate, ZOrdinate};

    fn edge_root(
        catalog: &mut LineageCatalog,
        member: MemberId,
        frame: GeographicFrame,
        points: &[Point; 2],
    ) -> RootId {
        let longitude = frame
            .longitude()
            .chart_connection(points[0].x, points[1].x)
            .expect("test edge longitudes are admitted")
            .retained();
        let coordinates =
            CoordSeq::try_from_points(points).expect("test source edge coordinates are admitted");
        let unit_weight = crate::geometry::ExactDyadic::one();
        let source_edge = catalog
            .register_source_path(
                &coordinates,
                SourcePathKind::Line {
                    row: 0,
                    endpoint_odd: true,
                },
                Some(&unit_weight),
            )
            .expect("test source path is admitted");
        catalog
            .edge_root(member, source_edge, longitude)
            .expect("test source root fits the catalog")
    }

    fn source_point(x: f64, y: f64, z: f64, m: f64) -> Point {
        Point::new_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)))
            .expect("test source point is finite")
    }

    fn mapped_partial_range(root: RootId) -> RootRange {
        RootRange::from_mapped(
            root,
            ExactRational::zero(),
            ExactRational::one(),
            ExactRational::from_f64(0.25),
            ExactRational::from_f64(0.75),
        )
        .expect("test root range is inside the unit interval")
    }

    fn catalog_edge() -> (LineageCatalog, MemberId, RootId) {
        let frame = GeographicFrame::crs84();
        let mut catalog = LineageCatalog::new(frame);
        let member = catalog.member().expect("test member fits the catalog");
        let points = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 20.0)];
        let root = edge_root(&mut catalog, member, frame, &points);
        (catalog, member, root)
    }

    #[test]
    fn local_roots_keep_the_original_source_edge_identity() {
        let frame = GeographicFrame::crs84();
        let mut catalog = LineageCatalog::new(frame);
        let dummy = CoordSeq::try_from_points(&[
            Point::new_raw_xy(-10.0, 0.0),
            Point::new_raw_xy(-5.0, 1.0),
        ])
        .expect("dummy source coordinates are admitted");
        catalog
            .register_source_path(
                &dummy,
                SourcePathKind::Line {
                    row: 0,
                    endpoint_odd: true,
                },
                None,
            )
            .expect("dummy source path is admitted");
        let member = catalog.member().expect("test member fits the catalog");
        let points = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 20.0)];
        let root = edge_root(&mut catalog, member, frame, &points);
        let roots = LineageRootCatalog {
            frame,
            roots: &catalog.roots,
            sources: &catalog.sources,
        };

        assert_eq!(RootCatalog::source_edge(&roots, root), 1);
    }

    #[test]
    fn edge_composition_retains_partial_root_support() {
        let (mut catalog, member, root) = catalog_edge();
        let parent = catalog
            .push_edge_use(member, vec![mapped_partial_range(root)], None)
            .expect("parent edge use is valid");

        let child = catalog
            .compose_edge_uses(
                member,
                [(parent, &ExactRational::zero(), &ExactRational::one())],
                None,
            )
            .expect("full child edge composes");
        let roots = &catalog.edge_use_at(child).roots;

        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].source_start(), &ExactRational::zero());
        assert_eq!(roots[0].source_end(), &ExactRational::one());
        assert_eq!(roots[0].producer_start(), &ExactRational::from_f64(0.25));
        assert_eq!(roots[0].producer_end(), &ExactRational::from_f64(0.75));
    }

    #[test]
    fn reversed_edge_composition_retains_partial_support_and_direction() {
        let (mut catalog, member, root) = catalog_edge();
        let parent = catalog
            .push_edge_use(member, vec![mapped_partial_range(root)], None)
            .expect("parent edge use is valid");

        let child = catalog
            .compose_edge_uses(
                member,
                [(parent, &ExactRational::one(), &ExactRational::zero())],
                None,
            )
            .expect("reversed child edge composes");
        let roots = &catalog.edge_use_at(child).roots;

        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].source_start(), &ExactRational::one());
        assert_eq!(roots[0].source_end(), &ExactRational::zero());
        assert_eq!(roots[0].producer_start(), &ExactRational::from_f64(0.25));
        assert_eq!(roots[0].producer_end(), &ExactRational::from_f64(0.75));
    }

    #[test]
    fn edge_composition_retains_endpoint_only_root_support() {
        let (mut catalog, member, root) = catalog_edge();
        let parent = catalog
            .push_edge_use(
                member,
                vec![
                    RootRange::point(
                        root,
                        ExactRational::from_f64(0.5),
                        ExactRational::from_f64(0.5),
                    )
                    .expect("endpoint-only root support is valid"),
                ],
                None,
            )
            .expect("parent edge use is valid");

        let child = catalog
            .compose_edge_uses(
                member,
                [(parent, &ExactRational::zero(), &ExactRational::one())],
                None,
            )
            .expect("child edge retains endpoint-only support");
        let roots = &catalog.edge_use_at(child).roots;

        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].source_start(), &ExactRational::from_f64(0.5));
        assert_eq!(roots[0].source_end(), &ExactRational::from_f64(0.5));
        assert_eq!(roots[0].producer_start(), &ExactRational::from_f64(0.5));
        assert_eq!(roots[0].producer_end(), &ExactRational::from_f64(0.5));
    }

    #[test]
    fn edge_composition_rejects_incompatible_inherited_restrictions() {
        let (mut catalog, member, root) = catalog_edge();
        let points = [Point::new_raw_xy(20.0, 30.0), Point::new_raw_xy(30.0, 40.0)];
        let second_root = edge_root(&mut catalog, member, GeographicFrame::crs84(), &points);
        let first = catalog
            .push_edge_use(
                member,
                vec![RootRange::whole(root)],
                Some(ChartRestriction::CutChord),
            )
            .expect("first restricted edge use is valid");
        let second = catalog
            .push_edge_use(
                member,
                vec![RootRange::whole(second_root)],
                Some(ChartRestriction::PolarCap {
                    pole: ChartPole::North,
                }),
            )
            .expect("second restricted edge use is valid");

        let result = catalog.compose_edge_uses(
            member,
            [
                (first, &ExactRational::zero(), &ExactRational::one()),
                (second, &ExactRational::zero(), &ExactRational::one()),
            ],
            None,
        );

        let _error = result.expect_err("incompatible chart restrictions must be rejected");
    }

    #[test]
    fn full_polygon_lineage_is_present_without_coordinate_records() {
        let mut catalog = LineageCatalog::new(GeographicFrame::crs84());
        let ShapeLineage::Polygon(lineage) = catalog
            .identity_shape(&Shape::Polygon(Polygon::full()))
            .unwrap()
        else {
            panic!("Full retains polygon presence");
        };
        assert!(lineage.rings.is_empty());
        let source =
            Shape::multi_polygon(CoordinateAxes::XY, vec![Polygon::full(), Polygon::full()]);
        let ShapeLineage::MultiPolygon { members } = catalog.identity_shape(&source).unwrap()
        else {
            panic!("multipart Full values retain their members");
        };
        assert_eq!(members.len(), 2);
        assert!(members.iter().all(|member| {
            member
                .as_ref()
                .is_some_and(|polygon| polygon.rings.is_empty())
        }));
        assert!(catalog.events.is_empty());
        assert!(catalog.edge_uses.is_empty());
    }

    #[test]
    #[expect(
        clippy::panic_in_result_fn,
        reason = "request-table assertions are the test oracle while Result propagates setup errors"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn repeated_lineage_contributors_share_one_root_request() -> Result<()> {
        let frame = GeographicFrame::crs84();
        let metric = crs84_metric();
        let metric_access = || Ok(&metric);
        let mut catalog = LineageCatalog::new(frame);
        let member = catalog.member()?;
        let points = [
            source_point(0.0, 0.0, 1.0, 11.0),
            source_point(10.0, 10.0, 9.0, 99.0),
        ];
        let root = edge_root(&mut catalog, member, frame, &points);
        let half = ExactRational::from_f64(0.5);
        let start = ExactRational::zero();
        let first = catalog.event(member, vec![RootRange::point(
            root,
            half.clone(),
            start.clone(),
        )?])?;
        let second = catalog.event(member, vec![RootRange::point(root, half, start)?])?;

        reset_root_range_mapping_counts();
        reset_root_work_counters();
        let resolved = catalog.resolve_vertex_ordinates(
            &[first, second],
            CoordinateAxes::XYZM,
            Some(&metric_access),
        )?;

        assert_eq!(root_request_table_builds(), 1);
        assert_eq!(root_work_counters().root_catalog_resolutions, 1);
        assert!(resolved.z.value().is_some());
        assert!(resolved.m.value().is_some());
        Ok(())
    }

    fn crs84_metric() -> crate::crs::GeodesicMetric {
        let model =
            crate::crs::metric_model(Some("OGC:CRS84")).expect("CRS84 metric model is available");
        crate::crs::GeodesicMetric::from_model(&model).expect("CRS84 metric is valid")
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn zero_length_root_resolves_original_records_independently() {
        let frame = GeographicFrame::crs84();
        let metric = crs84_metric();
        let metric_access = || Ok(&metric);
        let mut catalog = LineageCatalog::new(frame);
        let member = catalog.member().expect("test member fits the catalog");
        let start = source_point(12.0, 5.0, 10.0, 7.0);
        let end = source_point(12.0, 5.0, 20.0, 7.0);
        let forward = edge_root(&mut catalog, member, frame, &[start, end]);
        let reverse = edge_root(&mut catalog, member, frame, &[end, start]);
        let half = ExactRational::from_f64(0.5);
        let axes = CoordinateAxes::XYZM;
        let metric_access: &SourceArcMetricAccess<'_, '_, crate::crs::GeodesicMetric> =
            &metric_access;

        for root in [forward, reverse] {
            let middle = catalog
                .resolve_root(root, &half, axes, Some(metric_access))
                .expect("zero-length root resolves without choosing an endpoint");
            assert_eq!(middle.z.value(), None);
            assert_eq!(middle.m.value(), Some(7.0));

            let first = catalog
                .event(member, vec![
                    RootRange::point(root, ExactRational::zero(), ExactRational::zero()).unwrap(),
                ])
                .unwrap();
            let last = catalog
                .event(member, vec![
                    RootRange::point(root, ExactRational::one(), ExactRational::zero()).unwrap(),
                ])
                .unwrap();
            let collapsed = catalog
                .resolve_vertex_ordinates(&[first, last], axes, Some(metric_access))
                .unwrap();
            assert_eq!(collapsed.z.value(), Some(15.0));
            assert_eq!(collapsed.m.value(), Some(7.0));
        }

        let no_metric: Option<&SourceArcMetricAccess<'_, '_, crate::crs::GeodesicMetric>> = None;
        let first = catalog
            .resolve_root(forward, &ExactRational::zero(), axes, no_metric)
            .expect("authentic start endpoint needs no metric");
        let last = catalog
            .resolve_root(forward, &ExactRational::one(), axes, no_metric)
            .expect("authentic end endpoint needs no metric");
        assert_eq!(first.z.value(), Some(10.0));
        assert_eq!(last.z.value(), Some(20.0));
        assert_eq!(first.m.value(), Some(7.0));
        assert_eq!(last.m.value(), Some(7.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn pole_alias_zero_length_root_keeps_equal_bits_and_conflicts_on_m() {
        let frame = GeographicFrame::crs84();
        let metric = crs84_metric();
        let metric_access = || Ok(&metric);
        let mut catalog = LineageCatalog::new(frame);
        let member = catalog.member().expect("test member fits the catalog");
        let start = source_point(0.0, 90.0, -0.0, 10.0);
        let end = source_point(90.0, 90.0, -0.0, 20.0);
        let root = edge_root(&mut catalog, member, frame, &[start, end]);
        let reverse = edge_root(&mut catalog, member, frame, &[end, start]);
        let half = ExactRational::from_f64(0.5);
        let metric_access: &SourceArcMetricAccess<'_, '_, crate::crs::GeodesicMetric> =
            &metric_access;

        for root in [root, reverse] {
            let middle = catalog
                .resolve_root(root, &half, CoordinateAxes::XYZM, Some(metric_access))
                .expect("pole-alias zero-length root resolves symmetrically");

            assert_eq!(
                middle
                    .z
                    .value()
                    .expect("equal endpoint Z bits remain available")
                    .to_bits(),
                (-0.0_f64).to_bits()
            );
            assert_eq!(middle.m.value(), None);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn nonzero_subnormal_parallel_retains_its_source_fields() {
        let frame = GeographicFrame::crs84();
        let metric = crs84_metric();
        let metric_access = || Ok(&metric);
        let mut catalog = LineageCatalog::new(frame);
        let member = catalog.member().expect("test member fits the catalog");
        let start = source_point(0.0, 0.0, 10.0, 20.0);
        let end = source_point(f64::from_bits(1), 0.0, 30.0, 40.0);
        let root = edge_root(&mut catalog, member, frame, &[start, end]);
        let half = ExactRational::from_f64(0.5);
        let metric_access: &SourceArcMetricAccess<'_, '_, crate::crs::GeodesicMetric> =
            &metric_access;

        let result = catalog
            .resolve_root(root, &half, CoordinateAxes::XYZM, Some(metric_access))
            .expect("parallel arclength ratio does not require representable full length");
        assert_eq!(result.z.value(), Some(20.0));
        assert_eq!(result.m.value(), Some(30.0));
    }
}
