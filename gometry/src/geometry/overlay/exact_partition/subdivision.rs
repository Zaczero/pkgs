//! Preserve source-root traces while exact partitions emit subdivision children.

use super::*;
use crate::geometry::graph::CellSelection;
use crate::geometry::topology::TraceParameter;
use crate::work::{Unmetered, Work};

mod lineage;
use lineage::SubdivisionLineage;

#[derive(Clone, Copy)]
enum LineSource<'a> {
    LineString(&'a LineSeq),
    MultiLineString(&'a MultiLineString),
}

impl<'a> LineSource<'a> {
    const fn from_shape(shape: &'a Shape) -> Option<Self> {
        match shape {
            Shape::LineString(line) => Some(Self::LineString(line)),
            Shape::MultiLineString(lines) => Some(Self::MultiLineString(lines)),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => None,
        }
    }

    const fn kind(self) -> GeometryKind {
        match self {
            Self::LineString(_) => GeometryKind::LineString,
            Self::MultiLineString(_) => GeometryKind::MultiLineString,
        }
    }
}

fn source_line_ranges(source: LineSource<'_>) -> Result<Vec<Range<usize>>> {
    let mut ranges = Vec::with_capacity(match source {
        LineSource::LineString(_) => 1,
        LineSource::MultiLineString(lines) => lines.len(),
    });
    let mut offset = 0_usize;
    let mut push = |length: usize| -> Result<()> {
        let end = offset
            .checked_add(length.saturating_sub(1))
            .ok_or(ResourceError::SizeOverflow)?;
        ranges.push(offset..end);
        offset = end;
        Ok(())
    };
    match source {
        LineSource::LineString(line) => push(line.len())?,
        LineSource::MultiLineString(lines) => {
            for line in lines.iter() {
                push(line.len())?;
            }
        },
    }
    Ok(ranges)
}

fn polygon_source_ring_ranges(shape: &Shape) -> Result<Vec<Range<usize>>> {
    let polygons: &[Polygon] = match shape {
        Shape::Polygon(polygon) => std::slice::from_ref(polygon),
        Shape::MultiPolygon(polygons) => polygons.as_slice(),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => {
            return Err(GeometryErrorKind::Invalid(
                "subdivision ring traces require a polygonal source shape".into(),
            )
            .into());
        },
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    };
    let mut ranges = Vec::new();
    let mut offset = 0_usize;
    for polygon in polygons {
        for ring in polygon.rings() {
            let start = offset;
            for _ in ring.segment_pairs() {
                offset = offset.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            }
            ranges.push(start..offset);
        }
    }
    Ok(ranges)
}

fn collect_polygon_parts<'a>(shape: &'a Shape, polygons: &mut Vec<&'a Polygon>) {
    match shape {
        Shape::Polygon(polygon) => polygons.push(polygon),
        Shape::MultiPolygon(multipolygon) => polygons.extend(multipolygon.iter()),
        Shape::GeometryCollection(collection) => {
            for member in collection {
                collect_polygon_parts(member, polygons);
            }
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..)
        | crate::geometry::Shape::Extended(_) => {},
    }
}

fn same_published_polygon_xy(frame: GeographicFrame, left: XY, right: XY) -> Result<bool> {
    let longitude = frame.longitude();
    let left_x = longitude
        .canonicalize(left.x)
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?
        .get();
    let right_x = longitude
        .canonicalize(right.x)
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?
        .get();
    Ok(same_point(
        XY::new(left_x, left.y),
        XY::new(right_x, right.y),
    ))
}

pub(in crate::geometry) struct SubdivisionRootCatalog {
    inventory: ExactSourceInventory,
    frame: GeographicFrame,
}

impl SubdivisionRootCatalog {
    pub(in crate::geometry) fn needs_chart_vertex_cuts(
        shape: &Shape,
        bounds: Option<Bounds>,
        frame: GeographicFrame,
    ) -> bool {
        // The envelope certifies the common local case without another vertex
        // walk; wider envelopes need an edge-level chart check before rooting.
        if bounds.is_some_and(|bounds| {
            frame
                .longitude()
                .ordinary_chart_edge(bounds.minx(), bounds.maxx())
        }) {
            return false;
        }
        let mut needed = false;
        let Ok(()) = shape.try_for_each_segment_chain(|chain| {
            for segment in line_segments(chain) {
                needed |= !frame
                    .longitude()
                    .ordinary_chart_edge(segment.start.x, segment.end.x);
            }
            Ok::<_, std::convert::Infallible>(())
        });
        needed
    }

    pub(in crate::geometry) fn from_line_shape(
        shape: &Shape,
        frame: GeographicFrame,
    ) -> Result<(Self, Vec<SourceTrace>)> {
        let source = LineSource::from_shape(shape).ok_or_else(|| {
            GeometryErrorKind::Invalid(
                "ordinary subdivision roots require a line source shape".into(),
            )
        })?;
        let inventory = ExactSourceInventory::from_shapes(&[shape])?;
        let mut line_traces = Vec::with_capacity(match source {
            LineSource::LineString(_) => 1,
            LineSource::MultiLineString(lines) => lines.len(),
        });
        let mut source_edge = 0_usize;
        let mut work = Unmetered;
        let mut push_line = |line: &LineSeq| -> Result<()> {
            let mut edge_rows = Vec::with_capacity(line.len().saturating_sub(1));
            for _ in line.segment_pairs() {
                let root_index =
                    u32::try_from(source_edge).map_err(|_| ResourceError::SizeOverflow)?;
                source_edge = source_edge
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
                let zero = ExactRational::zero();
                let one = ExactRational::one();
                edge_rows.push(vec![RootRange::from_mapped_with_work(
                    RootId::from_index(root_index),
                    zero.clone(),
                    one.clone(),
                    zero,
                    one,
                    &mut work,
                )?]);
            }
            line_traces.push(SourceTrace::from_edge_rows(edge_rows, &mut work)?);
            Ok(())
        };
        match source {
            LineSource::LineString(line) => push_line(line)?,
            LineSource::MultiLineString(lines) => {
                for line in lines.iter() {
                    push_line(line)?;
                }
            },
        }
        if source_edge != inventory.source_segments.len() {
            return Err(GeometryErrorKind::Invalid(
                "subdivision root traces do not cover the original line inventory".into(),
            )
            .into());
        }
        Ok((Self { inventory, frame }, line_traces))
    }
    pub(in crate::geometry) fn from_polygon_shape(
        shape: &Shape,
        frame: GeographicFrame,
    ) -> Result<(Self, Vec<SourceTrace>)> {
        let ring_ranges = polygon_source_ring_ranges(shape)?;
        let inventory = ExactSourceInventory::from_shapes(&[shape])?;
        let source_edge_count = ring_ranges.iter().try_fold(0_usize, |count, range| {
            count
                .checked_add(range.len())
                .ok_or(ResourceError::SizeOverflow)
        })?;
        if source_edge_count != inventory.source_segments.len() {
            return Err(GeometryErrorKind::Invalid(
                "polygon root traces do not cover the original ring inventory".into(),
            )
            .into());
        }
        let mut traces = Vec::with_capacity(ring_ranges.len());
        let mut source_edge = 0_usize;
        let mut work = Unmetered;
        for range in ring_ranges {
            let mut edge_rows = Vec::with_capacity(range.len());
            while source_edge < range.end {
                let root = RootId::from_index(
                    u32::try_from(source_edge).map_err(|_| ResourceError::SizeOverflow)?,
                );
                let zero = ExactRational::zero();
                let one = ExactRational::one();
                edge_rows.push(vec![RootRange::from_mapped_with_work(
                    root,
                    zero.clone(),
                    one.clone(),
                    zero,
                    one,
                    &mut work,
                )?]);
                source_edge = source_edge
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
            traces.push(SourceTrace::from_edge_rows(edge_rows, &mut work)?);
        }
        Ok((Self { inventory, frame }, traces))
    }

    fn source_pair(&self, root: RootId) -> Result<[Point; 2]> {
        if let Some(RootSourceData::PlanarEdge(points)) =
            RootCatalog::source_root(&self.inventory.source_catalog, root)
        {
            return Ok(points);
        }
        let segment = self
            .inventory
            .source_segments
            .get(root.index())
            .ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "ordinary subdivision trace references an unknown original source edge".into(),
                )
            })?;
        Ok([segment.start.point(), segment.end.point()])
    }

    fn source_displacement(
        &self,
        source: &[Point; 2],
    ) -> Result<(crate::geographic::RetainedChartDisplacement, f64)> {
        let longitude = self.frame.longitude();
        let connection = longitude
            .chart_connection(source[0].x, source[1].x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        let displacement = connection.retained();
        Ok((displacement, displacement.delta_native(longitude)))
    }

    fn source_position(
        &self,
        root: RootId,
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Option<XY>> {
        if parameter.is_zero() || parameter.is_one() {
            return Ok(None);
        }
        let source = self.source_pair(root)?;
        let [start, end] = source;
        let (_, delta) = self.source_displacement(&source)?;
        let parameter = parameter.round_with_work(work)?;
        let lifted_x =
            crate::geometry::interpolate_subdivision_ordinate(start.x, start.x + delta, parameter);
        let y = crate::geometry::interpolate_subdivision_ordinate(start.y, end.y, parameter);
        let x = self
            .frame
            .longitude()
            .canonicalize(lifted_x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?
            .get();
        Ok(Some(XY::new(x, y)))
    }

    fn seam_parameter(&self, root: RootId, work: &mut impl Work) -> Result<Option<ExactRational>> {
        let source = self.source_pair(root)?;
        let start = source[0].x;
        if self
            .frame
            .longitude()
            .ordinary_chart_edge(source[0].x, source[1].x)
        {
            return Ok(None);
        }
        let (_, delta) = self.source_displacement(&source)?;
        if delta == 0.0 {
            return Ok(None);
        }
        let end = start + delta;
        let (low, high) = if start < end {
            (start, end)
        } else {
            (end, start)
        };
        let longitude = self.frame.longitude();
        let seam_index = ((low - longitude.half_period()) / longitude.period()).floor();
        let seam = longitude.half_period() + (seam_index + 1.0) * longitude.period();
        if seam <= low || seam >= high {
            return Ok(None);
        }
        let numerator = ExactRational::from_f64(seam)
            .try_subtract_with_work(&ExactRational::from_f64(start), work)?;
        let parameter = numerator.try_quotient_with_work(&ExactRational::from_f64(delta), work)?;
        Ok(Some(parameter))
    }
}

impl RootCatalog for SubdivisionRootCatalog {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        match RootCatalog::source_root(&self.inventory.source_catalog, root) {
            Some(RootSourceData::PlanarEdge(points))
                if points
                    .iter()
                    .any(|point| point.z().is_some() || point.m().is_some()) =>
            {
                Some(RootSourceData::ChartEdge {
                    frame: &self.frame,
                    points,
                    longitude: None,
                })
            },
            _ => self
                .inventory
                .source_segments
                .get(root.index())
                .map(|segment| RootSourceData::Point(segment.start.point())),
        }
    }

    fn source_record(&self, root: RootId) -> usize {
        if RootCatalog::source_root(&self.inventory.source_catalog, root).is_some() {
            RootCatalog::source_record(&self.inventory.source_catalog, root)
        } else {
            root.index()
        }
    }

    fn source_edge(&self, root: RootId) -> usize {
        root.index()
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        if RootCatalog::source_root(&self.inventory.source_catalog, root).is_some() {
            RootCatalog::source_vertex(&self.inventory.source_catalog, root, end)
        } else {
            usize::from(end)
        }
    }

    fn source_weight(&self, record: usize) -> Option<&ExactDyadic> {
        RootCatalog::source_weight(&self.inventory.source_catalog, record)
    }
}

struct SourceSpanTraceView {
    span: u32,
    reversed: bool,
}

struct SourceLineTraceViews {
    source_ids: Vec<usize>,
    views: Vec<Vec<SourceSpanTraceView>>,
}

pub(in crate::geometry) struct SubdivisionTraceRequest<'a, 'access, 'metric, M: ChartMetric, C> {
    pub(in crate::geometry) source_shape: &'a Shape,
    pub(in crate::geometry) source_traces: Option<&'a [SourceTrace]>,
    pub(in crate::geometry) roots: &'a C,
    pub(in crate::geometry) declared_axes: CoordinateAxes,
    pub(in crate::geometry) strict: bool,
    pub(in crate::geometry) clip_operands: [usize; 2],
    pub(in crate::geometry) context: &'a SourceArcContext<'access, 'metric, M>,
}

struct SourceLineSeamCut {
    parameter: ExactRational,
    coordinate: XY,
}

struct SourceLineRun {
    member: usize,
    nodes: Vec<NodeId>,
    trace_slices: Vec<(usize, TraceParameter, TraceParameter)>,
}

fn push_source_line_run<W: Work + ?Sized>(
    runs: &mut Vec<SourceLineRun>,
    member: usize,
    nodes: &mut Vec<NodeId>,
    trace_slices: &mut Vec<(usize, TraceParameter, TraceParameter)>,
    traced: bool,
    work: &mut W,
) -> Result<()> {
    if nodes.len() < 2 {
        nodes.clear();
        trace_slices.clear();
        return Ok(());
    }
    if traced {
        let expected_edges = nodes
            .len()
            .checked_sub(1)
            .ok_or(ResourceError::SizeOverflow)?;
        if trace_slices.len() != expected_edges {
            return Err(GeometryErrorKind::Invalid(
                "source line run vertices do not match their trace slices".into(),
            )
            .into());
        }
        work.charge_into_error(1)?;
    } else if !trace_slices.is_empty() {
        return Err(
            GeometryErrorKind::Invalid("untraced source line run has trace slices".into()).into(),
        );
    }
    runs.push(SourceLineRun {
        member,
        nodes: std::mem::take(nodes),
        trace_slices: std::mem::take(trace_slices),
    });
    Ok(())
}

pub(in crate::geometry) struct SubdivisionPart {
    pub shape: Shape,
    pub traces: Option<Vec<SourceTrace>>,
    pub polygon_traces: Option<Vec<SourceTrace>>,
}

fn resolve_traced_node_requests<'e, 'p, M: ChartMetric, C: RootCatalog, W: Work, F>(
    partition: &'p ExactPartition<'_>,
    embedding: &'e embedding::Embedding<'p>,
    nodes: &[NodeId],
    mut requests_by_node: Vec<Vec<RootRequest>>,
    request: &SubdivisionTraceRequest<'_, '_, '_, M, C>,
    work: &mut W,
    resolve_rows: &mut F,
) -> Result<ResolvedNodePoints<'e, 'p>>
where
    F: FnMut(&[RequestRowInput], &mut W) -> Result<Vec<NodeOrdinates>>,
{
    if !request.declared_axes.has_z() && !request.declared_axes.has_m() {
        return Ok(ResolvedNodePoints::from_embedding(embedding, None));
    }
    work.charge_into_error(
        u64::try_from(partition.node_count()).map_err(|_| ResourceError::SizeOverflow)?,
    )?;
    let mut by_node = vec![None; partition.node_count()];
    let mut request_rows = Vec::with_capacity(nodes.len());
    let mut request_row_nodes = Vec::with_capacity(nodes.len());
    for &node in nodes {
        work.charge_into_error(1)?;
        let requests = requests_by_node.get_mut(node.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("subdivision emission node is unknown".into())
        })?;
        if requests.is_empty() {
            // A cut-only site still owns a geometric output position. Only
            // nodes outside the live selection lack an entry in this table.
            #[expect(
                clippy::indexing_slicing,
                reason = "live nodes are issued by the partition that allocated the ordinate bank"
            )]
            let slot = &mut by_node[node.0 as usize];
            *slot = Some((ZOrdinate(None), MOrdinate(None)));
            continue;
        }
        request_rows.push(RequestRowInput {
            axes: request.declared_axes,
            requests: std::mem::take(requests),
        });
        request_row_nodes.push(node);
    }
    let ordinates = resolve_rows(&request_rows, work)?;
    if ordinates.len() != request_rows.len() {
        return Err(GeometryErrorKind::Invalid(
            "original-root resolution returned incomplete traced-node ordinates".into(),
        )
        .into());
    }
    for (node, ordinate) in request_row_nodes.into_iter().zip(ordinates) {
        let slot = by_node.get_mut(node.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("subdivision output node is outside its partition".into())
        })?;
        *slot = Some((ZOrdinate(ordinate.z.value()), MOrdinate(ordinate.m.value())));
    }
    Ok(ResolvedNodePoints::from_embedding(embedding, Some(by_node)))
}

impl ExactSourceInventory {
    pub(in crate::geometry) fn subdivision_parts<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        source_shape: &Shape,
        declared_axes: crate::geometry::CoordinateAxes,
        strict: bool,
        clip_operands: [usize; 2],
        budget: &mut ExpansionBudget,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<[Shape; 2]> {
        use crate::geometry::graph::selected_layout;

        // Publication follows this partition's computational coordinates.
        // SourceArcContext independently retains the original curve/CRS field.
        let geographic_frame = match partition.embedding_domain {
            super::embedding::EmbeddingDomain::Plane => None,
            super::embedding::EmbeddingDomain::Geographic(frame) => Some(frame),
        };
        let source_operand = 0;
        let operands = self.operand_count();
        if clip_operands
            .iter()
            .any(|&operand| operand >= operands || operand == source_operand)
        {
            return Err(GeometryErrorKind::Invalid(
                "exact subdivision clip operand is out of range".into(),
            )
            .into());
        }

        if let Some(line_source) = LineSource::from_shape(source_shape) {
            return self.subdivision_line_parts(
                partition,
                line_source,
                declared_axes,
                strict,
                clip_operands,
                context,
                budget,
            );
        }
        let preserved_spans = geographic_frame.is_some().then(|| {
            let mut roles = Vec::with_capacity(partition.spans.len());
            for span in 0..partition.spans.len() {
                roles.push(
                    partition
                        .provenance
                        .owners(span)
                        .iter()
                        .any(|&(source, _)| {
                            self.source_operands.get(source as usize).copied()
                                == Some(source_operand as u32)
                        }),
                );
            }
            roles
        });

        let drawing = super::retained::RetainedDrawing::build(partition, "subdivide", budget)?;
        let support = drawing.row_support(self, partition, false, &mut Unmetered)?;
        let mut node_parts = Vec::with_capacity(clip_operands.len());
        for &clip_operand in &clip_operands {
            node_parts.push(drawing.node_parts(selected_layout(
                &drawing.cells,
                &CellSelection::intersection_pair(&support, [source_operand, clip_operand]),
            ))?);
        }
        drop(support);
        let polygon_edge_roles = preserved_spans
            .as_ref()
            .map(|preserved_spans| {
                node_parts
                    .iter()
                    .map(|parts| drawing.polygon_edge_roles(parts, preserved_spans))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        let embedding = embedding::Embedding::from_retained(partition, drawing);

        let by_node = self.resolve_node_points(
            partition,
            &embedding,
            node_parts.iter().flat_map(NodeParts::nodes),
            declared_axes,
            context,
            None,
        )?;
        let mut parts = node_parts.into_iter();
        let mut polygon_edge_roles = polygon_edge_roles.unwrap_or_default().into_iter();
        let first_roles = polygon_edge_roles.next();
        let first_publication = match (first_roles, geographic_frame) {
            (Some(roles), Some(frame)) => Some((roles, frame, &mut *budget)),
            _ => None,
        };
        let first = self.node_parts_to_shape_resolved(
            parts
                .next()
                .expect("two subdivision plans produce two outputs"),
            &embedding,
            &by_node,
            declared_axes,
            strict,
            "subdivide",
            first_publication,
        )?;
        let second_roles = polygon_edge_roles.next();
        let second_publication = match (second_roles, geographic_frame) {
            (Some(roles), Some(frame)) => Some((roles, frame, &mut *budget)),
            _ => None,
        };
        let second = self.node_parts_to_shape_resolved(
            parts
                .next()
                .expect("two subdivision plans produce two outputs"),
            &embedding,
            &by_node,
            declared_axes,
            strict,
            "subdivide",
            second_publication,
        )?;
        Ok([first, second])
    }

    pub(in crate::geometry) fn subdivision_parts_with_roots<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        request: &SubdivisionTraceRequest<'_, '_, '_, M, SubdivisionRootCatalog>,
        evaluation_states: &mut RootEvaluationStates,
        budget: &mut ExpansionBudget,
        trace_work: &mut Unmetered,
    ) -> Result<[SubdivisionPart; 2]> {
        let roots = request.roots;
        let mut evaluation =
            RootEvaluationContext::new(roots, request.context.metric_access(), evaluation_states);
        let mut resolve_rows =
            |rows: &[RequestRowInput], work: &mut Unmetered| evaluation.resolve_rows(rows, work);
        if request.source_traces.is_none() {
            return self.subdivision_parts_traced(
                partition,
                request,
                budget,
                trace_work,
                &mut resolve_rows,
            );
        }
        if LineSource::from_shape(request.source_shape).is_some() {
            return self.subdivision_parts_traced(
                partition,
                request,
                budget,
                trace_work,
                &mut resolve_rows,
            );
        }
        self.subdivision_polygon_parts_with_roots(
            partition,
            request,
            budget,
            trace_work,
            &mut resolve_rows,
        )
    }

    pub(in crate::geometry) fn subdivision_polygon_parts_with_roots<
        M: ChartMetric,
        F: FnMut(&[RequestRowInput], &mut Unmetered) -> Result<Vec<NodeOrdinates>>,
    >(
        &self,
        partition: &ExactPartition<'_>,
        request: &SubdivisionTraceRequest<'_, '_, '_, M, SubdivisionRootCatalog>,
        budget: &mut ExpansionBudget,
        trace_work: &mut Unmetered,
        resolve_rows: &mut F,
    ) -> Result<[SubdivisionPart; 2]> {
        use crate::geometry::graph::selected_layout;

        let source_shape = request.source_shape;
        let source_traces = request.source_traces.ok_or_else(|| {
            GeometryErrorKind::Invalid("polygon subdivision source traces are missing".into())
        })?;
        let roots = request.roots;
        let declared_axes = request.declared_axes;
        let strict = request.strict;
        let clip_operands = request.clip_operands;
        let ring_ranges = polygon_source_ring_ranges(source_shape)?;
        if source_traces.len() != ring_ranges.len() {
            return Err(GeometryErrorKind::Invalid(
                "polygon source traces do not match the shell and hole rings".into(),
            )
            .into());
        }
        for (range, trace) in ring_ranges.iter().zip(source_traces) {
            if trace.edge_count() != range.len() {
                return Err(GeometryErrorKind::Invalid(
                    "polygon source trace edge count differs from its ring".into(),
                )
                .into());
            }
        }
        let operands = self.operand_count();
        if clip_operands
            .iter()
            .any(|&operand| operand >= operands || operand == 0)
        {
            return Err(GeometryErrorKind::Invalid(
                "exact subdivision clip operand is out of range".into(),
            )
            .into());
        }

        let preserved_spans = {
            let mut roles = Vec::with_capacity(partition.spans.len());
            for span in 0..partition.spans.len() {
                roles.push(
                    partition
                        .provenance
                        .owners(span)
                        .iter()
                        .any(|&(source, _)| {
                            self.source_operands.get(source as usize).copied() == Some(0)
                        }),
                );
            }
            roles
        };
        let drawing = super::retained::RetainedDrawing::build(partition, "subdivide", budget)?;
        let support = drawing.row_support(self, partition, false, trace_work)?;
        let mut node_parts = Vec::with_capacity(clip_operands.len());
        for &clip_operand in &clip_operands {
            node_parts.push(drawing.node_parts(selected_layout(
                &drawing.cells,
                &CellSelection::intersection_pair(&support, [0, clip_operand]),
            ))?);
        }
        drop(support);
        let polygon_edge_roles = node_parts
            .iter()
            .map(|parts| drawing.polygon_edge_roles(parts, &preserved_spans))
            .collect::<Result<Vec<_>>>()?;
        trace_work.charge_into_error(
            u64::try_from(partition.node_count()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut nodes = Vec::new();
        let mut seen = vec![false; partition.node_count()];
        for parts in &node_parts {
            for node in parts.nodes() {
                trace_work.charge_into_error(1)?;
                let admitted = seen.get_mut(node.0 as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "subdivision emission references an unknown node".into(),
                    )
                })?;
                if !*admitted {
                    *admitted = true;
                    nodes.push(node);
                }
            }
        }
        let views = self.source_line_trace_views(partition, trace_work)?;
        let lineage =
            SubdivisionLineage::new(self, &ring_ranges, &views.source_ids, source_traces)?;
        let polygon_requests = lineage.node_requests(partition, &drawing, &nodes, trace_work)?;
        let polygon_traces = lineage.polygon_traces(
            partition,
            &drawing,
            &node_parts,
            &polygon_edge_roles,
            &polygon_requests,
            trace_work,
        )?;
        let mut polygon_traces = polygon_traces.into_iter();
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        let by_node = resolve_traced_node_requests(
            partition,
            &embedding,
            &nodes,
            polygon_requests,
            request,
            trace_work,
            resolve_rows,
        )?;
        let old_polygon_xy = node_parts
            .iter()
            .map(|parts| Self::polygon_node_xy(&parts.polygons, embedding.coordinates()))
            .collect::<Vec<_>>();
        let first_old_polygon_xy = old_polygon_xy.first().ok_or_else(|| {
            GeometryErrorKind::Invalid("first subdivision polygon trace is unknown".into())
        })?;
        let second_old_polygon_xy = old_polygon_xy.get(1).ok_or_else(|| {
            GeometryErrorKind::Invalid("second subdivision polygon trace is unknown".into())
        })?;
        let mut node_parts = node_parts.into_iter();
        let mut polygon_edge_roles = polygon_edge_roles.into_iter();
        let first_roles = polygon_edge_roles.next().ok_or_else(|| {
            GeometryErrorKind::Invalid("first polygon edge-role plan is unknown".into())
        })?;
        let first_publication = Some((first_roles.clone(), roots.frame, &mut *budget));
        let first = self.node_parts_to_shape_resolved(
            node_parts.next().ok_or_else(|| {
                GeometryErrorKind::Invalid("first subdivision polygon part is unknown".into())
            })?,
            &embedding,
            &by_node,
            declared_axes,
            strict,
            "subdivide",
            first_publication,
        )?;
        let first_traces = self.align_published_polygon_traces(
            &first,
            first_old_polygon_xy,
            &first_roles,
            polygon_traces.next().ok_or_else(|| {
                GeometryErrorKind::Invalid("first polygon trace recipient is missing".into())
            })?,
            roots,
            roots.frame,
            trace_work,
        )?;
        let first_traces = (!first_traces.is_empty()).then_some(first_traces);
        let second_roles = polygon_edge_roles.next().ok_or_else(|| {
            GeometryErrorKind::Invalid("second polygon edge-role plan is unknown".into())
        })?;
        let second_publication = Some((second_roles.clone(), roots.frame, &mut *budget));
        let second = self.node_parts_to_shape_resolved(
            node_parts.next().ok_or_else(|| {
                GeometryErrorKind::Invalid("second subdivision polygon part is unknown".into())
            })?,
            &embedding,
            &by_node,
            declared_axes,
            strict,
            "subdivide",
            second_publication,
        )?;
        let second_traces = self.align_published_polygon_traces(
            &second,
            second_old_polygon_xy,
            &second_roles,
            polygon_traces.next().ok_or_else(|| {
                GeometryErrorKind::Invalid("second polygon trace recipient is missing".into())
            })?,
            roots,
            roots.frame,
            trace_work,
        )?;
        let second_traces = (!second_traces.is_empty()).then_some(second_traces);
        Ok([
            SubdivisionPart {
                shape: first,
                traces: None,
                polygon_traces: first_traces,
            },
            SubdivisionPart {
                shape: second,
                traces: None,
                polygon_traces: second_traces,
            },
        ])
    }

    fn subdivision_parts_traced<
        M: ChartMetric,
        C: RootCatalog,
        F: FnMut(&[RequestRowInput], &mut Unmetered) -> Result<Vec<NodeOrdinates>>,
    >(
        &self,
        partition: &ExactPartition<'_>,
        request: &SubdivisionTraceRequest<'_, '_, '_, M, C>,
        budget: &mut ExpansionBudget,
        trace_work: &mut Unmetered,
        resolve_rows: &mut F,
    ) -> Result<[SubdivisionPart; 2]> {
        let Some(source_traces) = request.source_traces else {
            let [left, right] = self.subdivision_parts(
                partition,
                request.source_shape,
                request.declared_axes,
                request.strict,
                request.clip_operands,
                budget,
                request.context,
            )?;
            return Ok([
                SubdivisionPart {
                    shape: left,
                    traces: None,
                    polygon_traces: None,
                },
                SubdivisionPart {
                    shape: right,
                    traces: None,
                    polygon_traces: None,
                },
            ]);
        };
        let source = LineSource::from_shape(request.source_shape).ok_or_else(|| {
            GeometryErrorKind::Invalid("source trace was attached to a non-line shape".into())
        })?;
        let ranges = source_line_ranges(source)?;
        if source_traces.len() != ranges.len() {
            return Err(GeometryErrorKind::Invalid(
                "source traces do not match the subdivision line members".into(),
            )
            .into());
        }
        for (trace, range) in source_traces.iter().zip(&ranges) {
            if trace.edge_count() != range.len() {
                return Err(GeometryErrorKind::Invalid(
                    "source trace edge count differs from its line member".into(),
                )
                .into());
            }
        }
        let operands = self.operand_count();
        if request
            .clip_operands
            .iter()
            .any(|&operand| operand >= operands || operand == 0)
        {
            return Err(GeometryErrorKind::Invalid(
                "exact subdivision clip operand is out of range".into(),
            )
            .into());
        }
        let drawing = super::retained::RetainedDrawing::build(partition, "subdivide", budget)?;
        let support = drawing.row_support(self, partition, false, trace_work)?;
        let mut selected = Vec::with_capacity(request.clip_operands.len());
        for &clip_operand in &request.clip_operands {
            selected.push(CellSelection::intersection_pair(&support, [
                0,
                clip_operand,
            ]));
        }
        drop(support);
        trace_work.charge_into_error(
            u64::try_from(partition.node_count()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        let views = self.source_line_trace_views(partition, trace_work)?;
        let mut run_plans = Vec::with_capacity(selected.len());
        for spans in &selected {
            run_plans.push(self.source_line_runs(
                partition, &embedding, &ranges, &views, spans, true, trace_work,
            )?);
        }
        let mut nodes = Vec::new();
        let mut seen = vec![false; partition.node_count()];
        for node in run_plans
            .iter()
            .flatten()
            .flat_map(|run| run.nodes.iter().copied())
        {
            trace_work.charge_into_error(1)?;
            let admitted = seen.get_mut(node.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("subdivision route references an unknown node".into())
            })?;
            if !*admitted {
                *admitted = true;
                nodes.push(node);
            }
        }
        let lineage = SubdivisionLineage::new(self, &ranges, &views.source_ids, source_traces)?;
        let requests = lineage.node_requests(
            partition,
            embedding
                .retained
                .as_ref()
                .expect("traced lines use encoded incidence"),
            &nodes,
            trace_work,
        )?;
        let traces = lineage.line_traces(&run_plans, &requests, trace_work)?;
        let by_node = resolve_traced_node_requests(
            partition,
            &embedding,
            &nodes,
            requests,
            request,
            trace_work,
            resolve_rows,
        )?;
        let mut parts = Vec::with_capacity(run_plans.len());
        for (runs, traces) in run_plans.into_iter().zip(traces) {
            parts.push(SubdivisionPart {
                shape: self.emit_source_line_shape(
                    source.kind(),
                    runs,
                    &by_node,
                    request.declared_axes,
                    request.strict,
                )?,
                traces: Some(traces),
                polygon_traces: None,
            });
        }
        let mut parts = parts.into_iter();
        Ok([
            parts.next().expect("two subdivision selections"),
            parts.next().expect("two subdivision selections"),
        ])
    }

    fn source_line_trace_views<W: Work + ?Sized>(
        &self,
        partition: &ExactPartition<'_>,
        work: &mut W,
    ) -> Result<SourceLineTraceViews> {
        let source_count = self
            .source_operands
            .iter()
            .filter(|&&operand| operand == 0)
            .count();
        let mut source_ids = Vec::with_capacity(source_count);
        for (source, &operand) in self.source_operands.iter().enumerate() {
            work.charge_into_error(1)?;
            if operand == 0 {
                source_ids.push(source);
            }
        }
        let views = partition.source_span_trace_views(&self.source_segments, &source_ids, work)?;
        if views.len() != source_ids.len() {
            return Err(GeometryErrorKind::Invalid(
                "ordinary source trace views do not match the source rows".into(),
            )
            .into());
        }
        Ok(SourceLineTraceViews { source_ids, views })
    }

    fn polygon_node_xy(polygons: &[Vec<Vec<NodeId>>], coordinates: &[XY]) -> Vec<Vec<Vec<XY>>> {
        polygons
            .iter()
            .map(|polygon| {
                polygon
                    .iter()
                    .map(|ring| {
                        ring.iter()
                            .map(|&node| embedding::Embedding::xy_at(coordinates, node))
                            .collect()
                    })
                    .collect()
            })
            .collect()
    }

    fn align_published_polygon_traces<W: Work>(
        &self,
        shape: &Shape,
        old_xy: &[Vec<Vec<XY>>],
        computed_edges: &[Vec<Vec<bool>>],
        source_traces: Vec<SourceTrace>,
        roots: &SubdivisionRootCatalog,
        frame: GeographicFrame,
        work: &mut W,
    ) -> Result<Vec<SourceTrace>> {
        let mut polygons = Vec::new();
        collect_polygon_parts(shape, &mut polygons);
        if polygons.len() != old_xy.len() || polygons.len() != computed_edges.len() {
            return Err(GeometryErrorKind::Invalid(
                "published polygons do not match their subdivision trace rows".into(),
            )
            .into());
        }
        let trace_count = source_traces.len();
        let mut source_traces = source_traces.into_iter();
        let mut traces = Vec::with_capacity(trace_count);
        for (polygon_index, polygon) in polygons.into_iter().enumerate() {
            let old_rings = old_xy.get(polygon_index).ok_or_else(|| {
                GeometryErrorKind::Invalid("unpublished polygon trace rows are unknown".into())
            })?;
            let edge_roles = computed_edges.get(polygon_index).ok_or_else(|| {
                GeometryErrorKind::Invalid("published polygon edge roles are unknown".into())
            })?;
            if old_rings.len() != edge_roles.len() || polygon.rings().count() != old_rings.len() {
                return Err(GeometryErrorKind::Invalid(
                    "published shell and hole rows do not match their source roles".into(),
                )
                .into());
            }
            for ((old_ring, roles), published_ring) in
                old_rings.iter().zip(edge_roles).zip(polygon.rings())
            {
                let source_trace = source_traces.next().ok_or_else(|| {
                    GeometryErrorKind::Invalid("polygon ring source trace is unknown".into())
                })?;
                let old_edge_count = old_ring.len().saturating_sub(1);
                if roles.len() != old_edge_count || source_trace.edge_count() != old_edge_count {
                    return Err(GeometryErrorKind::Invalid(
                        "polygon trace rows do not match their stored ring edges".into(),
                    )
                    .into());
                }
                let published = published_ring.coords();
                let published_edge_count = published.coord_count().saturating_sub(1);
                if published_edge_count == 0 {
                    return Err(GeometryErrorKind::Invalid(
                        "published polygon ring has no edges".into(),
                    )
                    .into());
                }
                let source_start = *old_ring.first().ok_or_else(|| {
                    GeometryErrorKind::Invalid("published polygon source ring is empty".into())
                })?;
                let mut published_start = None;
                for index in 0..published_edge_count {
                    if same_published_polygon_xy(
                        frame,
                        published.nth_coord(index).xy(),
                        source_start,
                    )? {
                        published_start = Some(index);
                        break;
                    }
                }
                let Some(published_start) = published_start else {
                    return Err(GeometryErrorKind::Invalid(
                        "published polygon ring lost its source start vertex".into(),
                    )
                    .into());
                };

                let mut slices = Vec::with_capacity(published_edge_count);
                let zero = ExactRational::zero();
                let one = ExactRational::one();
                let mut output_edge = 0_usize;
                for (edge, &computed) in roles.iter().enumerate() {
                    let target = *old_ring.get(edge.wrapping_add(1)).ok_or_else(|| {
                        GeometryErrorKind::Invalid("polygon trace endpoint is unknown".into())
                    })?;
                    let mut intermediate = Vec::new();
                    loop {
                        if output_edge >= published_edge_count {
                            let published_vertices = (0..published_edge_count)
                                .map(|index| published.nth_coord(index).xy())
                                .collect::<Vec<_>>();
                            return Err(GeometryErrorKind::Invalid(
                                format!(
                                    "polygon publication lost ring endpoint at source edge {edge}; start={published_start}, output_edge={output_edge}/{published_edge_count}, old_ring={old_ring:?}, published={published_vertices:?}"
                                )
                                .into(),
                            )
                            .into());
                        }
                        let endpoint_index = published_start
                            .checked_add(output_edge)
                            .and_then(|index| index.checked_add(1))
                            .ok_or(ResourceError::SizeOverflow)?
                            .checked_rem(published_edge_count)
                            .ok_or(ResourceError::SizeOverflow)?;
                        let endpoint = published.nth_coord(endpoint_index).xy();
                        output_edge = output_edge
                            .checked_add(1)
                            .ok_or(ResourceError::SizeOverflow)?;
                        if same_published_polygon_xy(frame, endpoint, target)? {
                            break;
                        }
                        intermediate.push(endpoint);
                    }
                    if computed {
                        let slice_count = intermediate
                            .len()
                            .checked_add(1)
                            .ok_or(ResourceError::SizeOverflow)?;
                        slices.extend(
                            std::iter::repeat_with(|| (edge, zero.clone(), one.clone()))
                                .take(slice_count),
                        );
                        continue;
                    }
                    if intermediate.is_empty() {
                        slices.push((edge, zero.clone(), one.clone()));
                        continue;
                    }
                    let cuts =
                        self.source_line_seam_cuts(&source_trace, edge, &zero, &one, roots, work)?;
                    if cuts.len() != intermediate.len() {
                        return Err(GeometryErrorKind::Invalid(
                            "published polygon seam vertices do not match their source trace"
                                .into(),
                        )
                        .into());
                    }
                    for (cut, &endpoint) in cuts.iter().zip(&intermediate) {
                        if !same_published_polygon_xy(frame, endpoint, cut.coordinate)? {
                            return Err(GeometryErrorKind::Invalid(
                                "published polygon seam vertex differs from its source trace"
                                    .into(),
                            )
                            .into());
                        }
                    }
                    let mut start = zero.clone();
                    for cut in cuts {
                        let end = cut.parameter;
                        slices.push((edge, start, end.clone()));
                        start = end;
                    }
                    slices.push((edge, start, one.clone()));
                }
                if output_edge != published_edge_count || slices.len() != published_edge_count {
                    return Err(GeometryErrorKind::Invalid(
                        "polygon publication added an untraced edge".into(),
                    )
                    .into());
                }
                slices.rotate_right(published_start);
                traces.push(source_trace.compose_edges(&slices, work)?);
            }
        }
        if source_traces.next().is_some() {
            return Err(GeometryErrorKind::Invalid(
                "polygon source traces include an unassigned ring".into(),
            )
            .into());
        }
        Ok(traces)
    }

    fn source_line_seam_cuts<W: Work>(
        &self,
        trace: &SourceTrace,
        source_edge: usize,
        start: &ExactRational,
        end: &ExactRational,
        roots: &SubdivisionRootCatalog,
        work: &mut W,
    ) -> Result<Vec<SourceLineSeamCut>> {
        if start.try_cmp_with_work(end, work)?.is_eq() {
            return Ok(Vec::new());
        }
        let start_requests = trace.requests_at(source_edge, start, work)?;
        let end_requests = trace.requests_at(source_edge, end, work)?;
        let mut cuts = Vec::<SourceLineSeamCut>::new();
        for start_request in start_requests {
            work.charge_into_error(1)?;
            let Some(end_request) = end_requests
                .iter()
                .find(|request| request.root() == start_request.root())
            else {
                continue;
            };
            let Some(root_parameter) = roots.seam_parameter(start_request.root(), work)? else {
                continue;
            };
            let root_order = start_request
                .parameter()
                .try_cmp_with_work(end_request.parameter(), work)?;
            if root_order.is_eq() {
                continue;
            }
            let before = start_request
                .parameter()
                .try_cmp_with_work(&root_parameter, work)?;
            let after = end_request
                .parameter()
                .try_cmp_with_work(&root_parameter, work)?;
            let crosses = if root_order.is_lt() {
                before.is_lt() && after.is_gt()
            } else {
                before.is_gt() && after.is_lt()
            };
            if !crosses {
                continue;
            }
            let root_width = end_request
                .parameter()
                .try_subtract_with_work(start_request.parameter(), work)?;
            let root_offset =
                root_parameter.try_subtract_with_work(start_request.parameter(), work)?;
            let edge_fraction = root_offset.try_quotient_with_work(&root_width, work)?;
            let edge_width = end.try_subtract_with_work(start, work)?;
            let parameter = start.try_add_with_work(
                &edge_width.try_product_with_work(&edge_fraction, work)?,
                work,
            )?;
            if parameter.try_cmp_with_work(start, work)?.is_le()
                || parameter.try_cmp_with_work(end, work)?.is_ge()
            {
                continue;
            }
            let coordinate = roots.source_position(start_request.root(), &root_parameter, work)?;
            let Some(coordinate) = coordinate else {
                return Err(GeometryErrorKind::Invalid(
                    "an original seam crossing has no source-chart position".into(),
                )
                .into());
            };
            let mut insert_at = cuts.len();
            let mut duplicate = false;
            for (index, existing) in cuts.iter().enumerate() {
                match parameter.try_cmp_with_work(&existing.parameter, work)? {
                    Ordering::Less => {
                        insert_at = index;
                        break;
                    },
                    Ordering::Equal => {
                        duplicate = true;
                        break;
                    },
                    Ordering::Greater => {},
                }
            }
            if !duplicate {
                cuts.insert(insert_at, SourceLineSeamCut {
                    parameter,
                    coordinate,
                });
            }
        }
        Ok(cuts)
    }

    fn subdivision_line_parts<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        source: LineSource<'_>,
        declared_axes: crate::geometry::CoordinateAxes,
        strict: bool,
        clip_operands: [usize; 2],
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut ExpansionBudget,
    ) -> Result<[Shape; 2]> {
        let drawing = super::retained::RetainedDrawing::build(partition, "subdivide", budget)?;
        let support = drawing.row_support(self, partition, false, &mut Unmetered)?;
        let mut selected = Vec::with_capacity(clip_operands.len());
        for &clip_operand in &clip_operands {
            selected.push(CellSelection::intersection_pair(&support, [
                0,
                clip_operand,
            ]));
        }
        drop(support);
        let embedding = embedding::Embedding::from_retained(partition, drawing);
        let views = self.source_line_trace_views(partition, &mut Unmetered)?;
        let ranges = source_line_ranges(source)?;
        let mut runs = Vec::with_capacity(selected.len());
        for selection in &selected {
            runs.push(self.source_line_runs(
                partition,
                &embedding,
                &ranges,
                &views,
                selection,
                false,
                &mut Unmetered,
            )?);
        }
        let by_node = self.resolve_node_points(
            partition,
            &embedding,
            runs.iter()
                .flatten()
                .flat_map(|run| run.nodes.iter().copied()),
            declared_axes,
            context,
            Some(0),
        )?;
        let mut outputs = Vec::with_capacity(runs.len());
        for runs in runs {
            outputs.push(self.emit_source_line_shape(
                source.kind(),
                runs,
                &by_node,
                declared_axes,
                strict,
            )?);
        }
        let mut outputs = outputs.into_iter();
        Ok([
            outputs.next().expect("two subdivision line selections"),
            outputs.next().expect("two subdivision line selections"),
        ])
    }

    fn source_line_runs<W: Work + ?Sized>(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &embedding::Embedding<'_>,
        ranges: &[Range<usize>],
        views: &SourceLineTraceViews,
        selected: &CellSelection,
        traced: bool,
        work: &mut W,
    ) -> Result<Vec<SourceLineRun>> {
        #[cfg(test)]
        SOURCE_LINE_RUNS_CALLS.with(|calls| {
            calls.set(calls.get().saturating_add(1));
        });
        let drawing = embedding
            .retained
            .as_ref()
            .expect("source runs use encoded incidence");
        if views.source_ids.len() != views.views.len() {
            return Err(GeometryErrorKind::Invalid(
                "exact subdivision line view remap does not match its source rows".into(),
            )
            .into());
        }
        work.charge_into_error(
            u64::try_from(selected.spans.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut runs = Vec::new();
        let mut path = Vec::new();
        let mut source_offset = 0_usize;
        for (member, range) in ranges.iter().enumerate() {
            work.charge_into_error(1)?;
            if range.start != source_offset {
                return Err(GeometryErrorKind::Invalid(
                    "line member source ranges are not contiguous".into(),
                )
                .into());
            }
            source_offset = range.end;
            let mut run = Vec::new();
            let mut trace_slices = Vec::new();
            for source in range.clone() {
                let (Some(full_source), Some(source_views)) = (
                    views.source_ids.get(source).copied(),
                    views.views.get(source),
                ) else {
                    continue;
                };
                if self.source_operands.get(full_source).copied() != Some(0) {
                    return Err(GeometryErrorKind::Invalid(
                        "exact subdivision line remap includes a clip-operand source".into(),
                    )
                    .into());
                }
                let segment = *self
                    .source_segments
                    .get(full_source)
                    .expect("line remap belongs to the staged segment columns");
                if source_views.is_empty() && same_point(segment.start, segment.end) {
                    let site = drawing.original_site(segment.start)?;
                    let node = NodeId(drawing.cells.graph.representative(site));
                    let node_selected = selected.node_selected(site as usize);
                    if !node_selected || run.last().is_some_and(|&last| last != node) {
                        push_source_line_run(
                            &mut runs,
                            member,
                            &mut run,
                            &mut trace_slices,
                            traced,
                            work,
                        )?;
                    }
                    if node_selected && run.is_empty() {
                        run.extend([node, node]);
                        if traced {
                            trace_slices.push((
                                source.wrapping_sub(range.start),
                                TraceParameter::Retained(ExactRational::zero()),
                                TraceParameter::Retained(ExactRational::one()),
                            ));
                        }
                    }
                }
                for view in source_views {
                    work.charge_into_error(1)?;
                    path.clear();
                    path.extend(drawing.source_span_atoms(view.span as usize));
                    if view.reversed {
                        path.reverse();
                        for (_, nodes) in &mut path {
                            nodes.reverse();
                        }
                    }
                    let source_edge = source
                        .checked_sub(range.start)
                        .ok_or(ResourceError::SizeOverflow)?;
                    let parameter = |node| -> Result<TraceParameter> {
                        let known = drawing.endpoint_images(partition, node, segment)?;
                        if known[0] {
                            return Ok(TraceParameter::Retained(ExactRational::zero()));
                        }
                        if known[1] {
                            return Ok(TraceParameter::Retained(ExactRational::one()));
                        }
                        Ok(TraceParameter::Projected(drawing.source_parameter(
                            partition,
                            node,
                            segment,
                            drawing.source_spans_at(node).filter(|&span| {
                                partition
                                    .owners(span)
                                    .iter()
                                    .any(|&(owner, _)| owner as usize == full_source)
                            }),
                        )?))
                    };
                    for &(atom, [start, end]) in &path {
                        if !drawing.atom_selected(atom, selected) {
                            for (position, node) in [start, end].into_iter().enumerate() {
                                if position == 1 {
                                    push_source_line_run(
                                        &mut runs,
                                        member,
                                        &mut run,
                                        &mut trace_slices,
                                        traced,
                                        work,
                                    )?;
                                }
                                let site = drawing.cells.graph.node_image(node.0);
                                if selected.node_selected(site as usize) {
                                    if run.last().is_some_and(|&last| last != node) {
                                        push_source_line_run(
                                            &mut runs,
                                            member,
                                            &mut run,
                                            &mut trace_slices,
                                            traced,
                                            work,
                                        )?;
                                    }
                                    if run.is_empty() {
                                        run.extend([node, node]);
                                        if traced {
                                            let point = parameter(node)?;
                                            trace_slices.push((source_edge, point.clone(), point));
                                        }
                                    }
                                }
                            }
                            continue;
                        }
                        if run.last().is_some_and(|&last| last != start) {
                            push_source_line_run(
                                &mut runs,
                                member,
                                &mut run,
                                &mut trace_slices,
                                traced,
                                work,
                            )?;
                        }
                        if start != end && matches!(run.as_slice(), [first, last] if first == last)
                        {
                            run.truncate(1);
                            trace_slices.clear();
                        }
                        if run.is_empty() {
                            run.push(start);
                        }
                        if run.last().copied() != Some(end) || run.len() == 1 {
                            run.push(end);
                            if traced {
                                trace_slices.push((
                                    source_edge,
                                    parameter(start)?,
                                    parameter(end)?,
                                ));
                            }
                        }
                    }
                }
            }
            push_source_line_run(&mut runs, member, &mut run, &mut trace_slices, traced, work)?;
        }
        if source_offset != views.source_ids.len() {
            return Err(GeometryErrorKind::Invalid(
                "line member source ranges omit partition source segments".into(),
            )
            .into());
        }
        Ok(runs)
    }

    fn emit_source_line_shape(
        &self,
        source_kind: GeometryKind,
        runs: Vec<SourceLineRun>,
        by_node: &ResolvedNodePoints,
        declared_axes: crate::geometry::CoordinateAxes,
        strict: bool,
    ) -> Result<Shape> {
        let node_runs = runs.into_iter().map(|run| run.nodes).collect::<Vec<_>>();

        let line_axes = bucket_axes(
            node_runs.iter().flatten().copied(),
            by_node,
            declared_axes,
            strict,
            "subdivide",
        )?;
        let coordinates = by_node.coordinates();
        let mut lines = Vec::with_capacity(node_runs.len());
        for run in node_runs {
            let mut points = Vec::with_capacity(run.len());
            for node in run {
                points.push(with_axes(
                    by_node.point(node, embedding::Embedding::xy_at(coordinates, node)),
                    line_axes,
                ));
            }
            lines.push(LineSeq::from_proven(CoordSeq::try_from_points(&points)?));
        }
        if lines.is_empty() {
            return Ok(Shape::typed_empty(source_kind, declared_axes));
        }
        Ok(Shape::narrow_lines(line_axes, lines))
    }
}

impl ExactPartition<'_> {
    /// Resolve clocks along a nondegenerate original carrier. Only stored-site
    /// identity proves an endpoint; a rounded crossing at the same XY does not.
    pub(super) fn source_parameter(
        &self,
        segment: Segment,
    ) -> impl Fn(NodeId) -> Result<ExactRational> + '_ {
        let source_start = PointKey::new(segment.start);
        let source_end = PointKey::new(segment.end);
        move |node: NodeId| -> Result<ExactRational> {
            if let Some(key) = self.stored_key(node.0 as usize) {
                if key == source_start {
                    #[cfg(test)]
                    SOURCE_SPAN_ENDPOINT_PARAMETERS
                        .with(|count| count.set(count.get().saturating_add(1)));
                    return Ok(ExactRational::zero());
                }
                if key == source_end {
                    #[cfg(test)]
                    SOURCE_SPAN_ENDPOINT_PARAMETERS
                        .with(|count| count.set(count.get().saturating_add(1)));
                    return Ok(ExactRational::one());
                }
            }
            #[cfg(test)]
            SOURCE_SPAN_INTERIOR_PARAMETERS.with(|count| count.set(count.get().saturating_add(1)));
            let point = self.exact(node)?;
            let [numerator, denominator] = parameter_along(segment, &point)?;
            ExactRational::new(numerator, denominator)
        }
    }

    fn source_span_trace_views<W: Work + ?Sized>(
        &self,
        source_segments: &[Segment],
        source_ids: &[usize],
        work: &mut W,
    ) -> Result<Vec<Vec<SourceSpanTraceView>>> {
        let views = self.source_span_views(source_segments)?;
        let mut total = 0_usize;
        for &source in source_ids {
            let row = views.get(source).ok_or_else(|| {
                GeometryErrorKind::Invalid("source span trace row is unknown".into())
            })?;
            total = total
                .checked_add(row.len())
                .ok_or(ResourceError::SizeOverflow)?;
        }
        work.charge_into_error(u64::try_from(total).map_err(|_| ResourceError::SizeOverflow)?)?;
        let mut traced = Vec::with_capacity(source_ids.len());
        for &source in source_ids {
            work.charge_into_error(1)?;
            let segment = *source_segments.get(source).ok_or_else(|| {
                GeometryErrorKind::Invalid("source span trace row is unknown".into())
            })?;
            let source_parameter = self.source_parameter(segment);
            let row = views.get(source).ok_or_else(|| {
                GeometryErrorKind::Invalid("source span view row is unknown".into())
            })?;
            let mut output = Vec::with_capacity(row.len());
            for &(span, reversed) in row {
                work.charge_into_error(1)?;
                let span_data = self.spans.get(span as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "source span trace references an unknown exact span".into(),
                    )
                })?;
                let [start, end] = if reversed {
                    [span_data.end, span_data.start]
                } else {
                    [span_data.start, span_data.end]
                };
                let start_parameter = source_parameter(start)?;
                let end_parameter = source_parameter(end)?;
                if start_parameter.try_cmp(&end_parameter)?.is_ge() {
                    return Err(GeometryErrorKind::Invalid(
                        "source span trace does not advance along its edge".into(),
                    )
                    .into());
                }
                output.push(SourceSpanTraceView { span, reversed });
            }
            traced.push(output);
        }
        Ok(traced)
    }
}

#[cfg(test)]
mod tests;
