use std::borrow::Cow;

use super::{
    ChartMetric, CoordinateAxes, ExactLineEmission, ExactPartition, ExactRational,
    ExactSourceInventory, GeometryErrorKind, MOrdinate, NodeId, Point, Result, SourceArcContext,
    XY, ZOrdinate, embedding, interpolate_ordinate, parameter_along, resolve_source_root,
};
use crate::geometry::ordinates::{
    self, NodeOrdinates, OriginalValueId, OriginalValueSite, SourceArcRequest, SourceValue,
    affine_source_measure_estimate, resolve_original_values, source_arc_measure_estimate,
};
use crate::work::Unmetered;

mod routed;

struct PointSourceValue {
    node: u32,
    operand: u32,
    value: SourceValue,
}

/// Operation-local original-record bindings and reusable per-site resolution
/// storage. Point bindings are sorted once instead of scanning every original
/// isolated point and collapsed carrier for each emitted node.
pub(in crate::geometry) struct SourceRecordScratch {
    points: Vec<PointSourceValue>,
    values: Vec<SourceValue>,
    /// Incident original-edge/atom pairs, reused across routed sites.
    routed_sources: Vec<(u32, usize)>,
    /// Lazy `(node, original operand, unique edge)` incidence for scoped output.
    /// High-valence shared sites must not rescan every other recipient's edges.
    scoped_bindings: Option<Vec<(u32, u32, u32)>>,
}

impl SourceRecordScratch {
    pub(in crate::geometry) fn new(
        inventory: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
        axes: CoordinateAxes,
    ) -> Self {
        if !axes.has_z() && !axes.has_m() {
            return Self {
                points: Vec::new(),
                values: Vec::new(),
                routed_sources: Vec::new(),
                scoped_bindings: None,
            };
        }
        let mut points = Vec::new();
        if inventory.source_metric_states.is_some() {
            for &(node, source) in &partition.point_sources {
                let Some((_, owner)) = inventory.source_catalog.original_edge_path(source as usize)
                else {
                    continue;
                };
                for end in [false, true] {
                    points.push(PointSourceValue {
                        node: node.0,
                        operand: inventory
                            .source_operands
                            .get(source as usize)
                            .copied()
                            .expect("source operand was admitted"),
                        value: inventory
                            .source_catalog
                            .original_vertex_value(OriginalValueId {
                                record: owner.record,
                                site: OriginalValueSite::Vertex(
                                    owner.endpoint_vertex(source as usize, end),
                                ),
                            })
                            .expect("source edge endpoint has an original record"),
                    });
                }
            }
        }
        for (source, &vertex) in inventory.isolated_sources.iter().enumerate() {
            let node = partition
                .point_nodes
                .get(source)
                .expect("isolated source owns a node");
            let operand = inventory
                .isolated_operands
                .get(source)
                .copied()
                .expect("isolated source owns an operand");
            points.push(PointSourceValue {
                node: node.0,
                operand,
                value: inventory
                    .source_catalog
                    .original_vertex_value(OriginalValueId {
                        record: vertex.record,
                        site: OriginalValueSite::Vertex(vertex.vertex),
                    })
                    .expect("isolated source retains its original record"),
            });
        }
        points.sort_unstable_by_key(|value| (value.node, value.operand));
        Self {
            points,
            values: Vec::new(),
            routed_sources: Vec::new(),
            scoped_bindings: None,
        }
    }

    fn begin(&mut self, nodes: impl Iterator<Item = NodeId>, source_scope: Option<u32>) {
        self.values.clear();
        for node in nodes {
            let first = self.points.partition_point(|record| {
                record.node < node.0
                    || (record.node == node.0
                        && source_scope.is_some_and(|scope| record.operand < scope))
            });
            for record in self.points.iter().skip(first).take_while(|record| {
                record.node == node.0 && source_scope.is_none_or(|scope| record.operand == scope)
            }) {
                self.values.push(record.value);
            }
        }
    }

    fn prepare_scoped_bindings(
        &mut self,
        inventory: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
    ) {
        if self.scoped_bindings.is_some() {
            return;
        }
        let mut bindings = Vec::new();
        for node in 0..partition.node_count() {
            let node = NodeId(u32::try_from(node).expect("admitted exact node"));
            for &unique in inventory.node_bindings(node, partition) {
                for &(source, _) in inventory.provenance.owners(unique as usize) {
                    bindings.push((node.0, inventory.source_operand(source as usize), unique));
                }
            }
        }
        bindings.sort_unstable();
        bindings.dedup();
        self.scoped_bindings = Some(bindings);
    }

    fn finish(
        &mut self,
        inventory: &ExactSourceInventory,
        axes: CoordinateAxes,
    ) -> Result<(ZOrdinate, MOrdinate)> {
        resolve_original_values(&mut self.values, axes, |record| {
            inventory.source_catalog.original_record_weight(record)
        })
    }
}

/// A node slot distinguishes no evaluation from evaluation with no surviving field.
pub(super) type ResolvedNodeOrdinates = Option<(ZOrdinate, MOrdinate)>;

pub(in crate::geometry) struct ResolvedNodePoints<'e, 'p> {
    embedding: &'e embedding::Embedding<'p>,
    by_node: Option<Cow<'e, [ResolvedNodeOrdinates]>>,
    components: Option<ComponentRequests>,
}

/// Requested axes of selected components, ordered exactly as the emitted parts.
pub(super) struct ComponentRequests {
    pub(super) points: Vec<CoordinateAxes>,
    pub(super) lines: Vec<CoordinateAxes>,
    pub(super) polygons: Vec<CoordinateAxes>,
    /// Original-record requests at emitted point sites.
    pub(super) point_nodes: Vec<Option<CoordinateAxes>>,
    /// Difference requests fields from the minuend, but still evaluates all donors.
    pub(super) first_row_only: bool,
}

impl ComponentRequests {
    /// Field demand from selected original donors at a published point site.
    pub(super) fn point_demand(&self, node: NodeId) -> CoordinateAxes {
        self.point_nodes
            .get(node.0 as usize)
            .copied()
            .flatten()
            .expect("selected point has original request storage")
    }

    /// Lend a selected point's demand and the policy for admitting its donors.
    fn point_demand_mut(&mut self, node: NodeId) -> Option<(&mut CoordinateAxes, bool)> {
        let demand = self.point_nodes.get_mut(node.0 as usize)?.as_mut()?;
        Some((demand, self.first_row_only))
    }
}

impl ResolvedNodePoints<'_, '_> {
    pub(in crate::geometry) fn coordinates(&self) -> &[XY] {
        self.embedding.coordinates()
    }

    pub(in crate::geometry) fn get(&self, node: NodeId, xy: XY) -> Option<Point> {
        let Some(by_node) = &self.by_node else {
            return Some(Point::new_raw_xy(xy.x, xy.y));
        };
        let (z, m) = by_node.get(node.0 as usize).copied().flatten()?;
        Some(Point::new_raw_axes(xy.x, xy.y, z, m))
    }

    pub(in crate::geometry) fn ordinates(&self, node: NodeId) -> Option<(ZOrdinate, MOrdinate)> {
        self.by_node
            .as_ref()
            .map_or(Some((ZOrdinate(None), MOrdinate(None))), |by_node| {
                by_node.get(node.0 as usize).copied().flatten()
            })
    }

    pub(super) const fn components(&self) -> Option<&ComponentRequests> {
        self.components.as_ref()
    }

    pub(in crate::geometry) fn point(&self, node: NodeId, xy: XY) -> Point {
        self.get(node, xy)
            .expect("emitted node has a resolved point")
    }
}

impl<'e, 'p> ResolvedNodePoints<'e, 'p> {
    pub(super) fn from_embedding(
        embedding: &'e embedding::Embedding<'p>,
        by_node: Option<Vec<ResolvedNodeOrdinates>>,
    ) -> Self {
        Self {
            embedding,
            by_node: by_node.map(Cow::Owned),
            components: None,
        }
    }

    /// Borrow recipient-scoped scratch while the caller serializes one row.
    pub(super) fn from_borrowed_embedding(
        embedding: &'e embedding::Embedding<'p>,
        by_node: Option<&'e [ResolvedNodeOrdinates]>,
    ) -> Self {
        Self {
            embedding,
            by_node: by_node.map(Cow::Borrowed),
            components: None,
        }
    }
}

impl ExactSourceInventory {
    /// Sample one exact chosen parameter without granting original-vertex identity.
    ///
    /// Nearest exact events and certified Cartesian/chart projections share the
    /// source evaluators and their M allowances. Actual endpoint-image bindings
    /// enter through `original_vertex_value` instead; even a projected zero or
    /// one remains an interior contributor here.
    fn exact_source_sample<M: ChartMetric>(
        &self,
        source: u32,
        parameter: &ExactRational,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Option<SourceValue>> {
        let Some(points) = self.source_ordinate_points(source)? else {
            return Ok(None);
        };
        let Some((_, owner)) = self.source_catalog.original_edge_path(source as usize) else {
            return Ok(None);
        };
        let id = OriginalValueId {
            record: owner.record,
            site: OriginalValueSite::Interior {
                source: source as usize,
            },
        };
        let mut work = Unmetered;
        match context.domain() {
            crate::geometry::TopologyDomain::Cartesian => {
                let (numerator, denominator) = parameter.components();
                Ok(Some(SourceValue {
                    id,
                    z: if axes.has_z() {
                        interpolate_ordinate(points[0].z(), points[1].z(), numerator, denominator)?
                    } else {
                        None
                    },
                    m: if axes.has_m() {
                        affine_source_measure_estimate(&points, parameter, 0.0, &mut work)?
                    } else {
                        None
                    },
                }))
            },
            crate::geometry::TopologyDomain::Chart(frame) => {
                let eligible = CoordinateAxes::new(
                    crate::geometry::HasZ(
                        axes.has_z() && points.iter().all(|point| point.z().is_some()),
                    ),
                    crate::geometry::HasM(
                        axes.has_m() && points.iter().all(|point| point.m().is_some()),
                    ),
                );
                if !eligible.has_z() && !eligible.has_m() {
                    return Ok(None);
                }
                let longitude = frame
                    .longitude()
                    .chart_connection(points[0].x, points[1].x)
                    .map(crate::geographic::ChartConnection::retained)
                    .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
                let request =
                    SourceArcRequest::new(frame, &points, eligible, parameter, || Ok(longitude))?;
                let state = self
                    .source_metric_states
                    .as_ref()
                    .and_then(|states| states.get(source as usize))
                    .expect("attributed sources retain evaluator state");
                let mut metric_state = state.get();
                let mut fraction = None;
                let z_axes = CoordinateAxes::new(
                    crate::geometry::HasZ(eligible.has_z()),
                    crate::geometry::HasM(false),
                );
                let z = if z_axes.has_z() {
                    resolve_source_root(
                        frame,
                        &points,
                        longitude,
                        parameter,
                        z_axes,
                        context.metric_access(),
                        &mut metric_state,
                        &mut fraction,
                        &mut work,
                    )
                    .map(NodeOrdinates::z_value)
                } else {
                    Ok(None)
                };
                state.set(metric_state);
                let z = z?;
                let m = source_arc_measure_estimate(
                    &request,
                    || {
                        context.metric_access().map_or_else(
                        ||Err(crate::crs::CrsError::invalid("geographic source-ordinate carry requires a CRS metric authority; no source CRS was supplied")),
                        |access|access(),
                    )
                    },
                    &mut metric_state,
                    &mut fraction,
                    0.0,
                    &mut work,
                )?;
                state.set(metric_state);
                Ok(Some(SourceValue { id, z, m }))
            },
            crate::geometry::TopologyDomain::Spherical(_) => Err(GeometryErrorKind::Invalid(
                "normal-arc source samples require the spherical producer".into(),
            )
            .into()),
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "node_bindings is a CSR row lookup for a NodeId admitted by the same ExactPartition"
    )]
    pub(super) fn node_bindings<'a>(
        &self,
        node: NodeId,
        partition: &'a ExactPartition<'_>,
    ) -> &'a [u32] {
        let Some(bindings) = &partition.ordinate_bindings else {
            return &[];
        };
        let index = node.0 as usize;
        let start = bindings.starts[index] as usize;
        let end = bindings.starts[index + 1] as usize;
        &bindings.unique[start..end]
    }

    pub(super) fn source_ordinate_points(&self, source: u32) -> Result<Option<[Point; 2]>> {
        match ordinates::RootCatalog::source_root(
            &self.source_catalog,
            ordinates::RootId::from_index(source),
        ) {
            Some(ordinates::RootSourceData::PlanarEdge(points)) => Ok(Some(points)),
            Some(_) => unreachable!("Cartesian source catalog contains planar edges"),
            None if source as usize >= self.source_catalog.edge_count() => Ok(None),
            None => Err(GeometryErrorKind::Invalid(
                "exact partition ordinate binding references an unknown source".into(),
            )
            .into()),
        }
    }

    pub(super) fn resolve_node_ordinates<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &embedding::Embedding<'_>,
        node: NodeId,
        axes: crate::geometry::CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
        scratch: &mut SourceRecordScratch,
    ) -> Result<(ZOrdinate, MOrdinate)> {
        if !axes.has_z() && !axes.has_m() {
            return Ok((ZOrdinate(None), MOrdinate(None)));
        }
        if let Some(retained) = &embedding.retained {
            return self.resolve_routed_node_ordinates(
                partition,
                retained,
                node,
                axes,
                context,
                source_scope,
                scratch,
            );
        }
        self.resolve_source_arrangement_ordinates(
            partition,
            node,
            axes,
            context,
            source_scope,
            scratch,
        )
    }

    /// Evaluate original fields at an exact node of the admitted source arrangement.
    ///
    /// This attribute-only lookup uses original source incidence and exact
    /// parameters. It does not supply coordinates or describe an encoded output
    /// site's contributors. Publication must use the working drawing's resolver.
    #[expect(
        clippy::indexing_slicing,
        reason = "unique, source, and point IDs come from this inventory's checked provenance and partition"
    )]
    pub(in crate::geometry) fn resolve_source_arrangement_ordinates<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        node: NodeId,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
        scratch: &mut SourceRecordScratch,
    ) -> Result<(ZOrdinate, MOrdinate)> {
        if !axes.has_z() && !axes.has_m() {
            return Ok((ZOrdinate(None), MOrdinate(None)));
        }
        scratch.begin(std::iter::once(node), source_scope);
        if source_scope.is_some() {
            scratch.prepare_scoped_bindings(self, partition);
        }
        let scoped = if let Some(scope) = source_scope {
            let all = scratch
                .scoped_bindings
                .as_ref()
                .expect("scoped incidence was prepared");
            let first =
                all.partition_point(|&(site, operand, _)| (site, operand) < (node.0, scope));
            let last =
                all.partition_point(|&(site, operand, _)| (site, operand) <= (node.0, scope));
            &all[first..last]
        } else {
            &[]
        };
        let bindings = if source_scope.is_none() {
            self.node_bindings(node, partition)
        } else {
            &[]
        };
        if !bindings.is_empty() || !scoped.is_empty() {
            let point = partition.exact(node)?;
            for unique in bindings
                .iter()
                .copied()
                .chain(scoped.iter().map(|&(_, _, unique)| unique))
            {
                // The parameter from the unique segment's start, and from its
                // end for a source stored in reverse.
                let [num, den] = parameter_along(partition.unique[unique as usize], &point)?;
                let from_end = den.clone().try_subtract(num.clone())?;
                for &(source, reversed) in self.provenance.owners(unique as usize) {
                    if source_scope.is_some_and(|operand| {
                        self.source_operands.get(source as usize).copied() != Some(operand)
                    }) {
                        continue;
                    }
                    let along = if reversed { &from_end } else { &num };
                    let Some((_, owner)) = self.source_catalog.original_edge_path(source as usize)
                    else {
                        continue;
                    };
                    let path = owner.record;
                    let at_start = along.is_zero();
                    let at_end = if reversed {
                        num.is_zero()
                    } else {
                        from_end.is_zero()
                    };
                    if at_start || at_end {
                        scratch.values.push(
                            self.source_catalog
                                .original_vertex_value(OriginalValueId {
                                    record: path,
                                    site: OriginalValueSite::Vertex(
                                        owner.endpoint_vertex(source as usize, at_end),
                                    ),
                                })
                                .expect("source endpoint has an original record"),
                        );
                        continue;
                    }
                    let parameter = ExactRational::new(along.clone(), den.clone())?;
                    if let Some(value) =
                        self.exact_source_sample(source, &parameter, axes, context)?
                    {
                        scratch.values.push(value);
                    }
                }
            }
        }
        scratch.finish(self, axes)
    }

    pub(in crate::geometry) fn resolve_line_emission_points<
        'e,
        'p,
        M: ChartMetric,
        I: IntoIterator<Item = NodeId>,
    >(
        &self,
        partition: &ExactPartition<'_>,
        emission: &'e ExactLineEmission<'p>,
        nodes: I,
        declared_axes: crate::geometry::CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
    ) -> Result<ResolvedNodePoints<'e, 'p>> {
        self.resolve_node_points(
            partition,
            &emission.embedding,
            nodes,
            declared_axes,
            context,
            source_scope,
        )
    }

    pub(super) fn resolve_node_points<'e, 'p, M: ChartMetric, I: IntoIterator<Item = NodeId>>(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &'e embedding::Embedding<'p>,
        nodes: I,
        declared_axes: crate::geometry::CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
    ) -> Result<ResolvedNodePoints<'e, 'p>> {
        self.resolve_node_points_for_components(
            partition,
            embedding,
            nodes,
            declared_axes,
            context,
            source_scope,
            None,
        )
    }

    pub(super) fn resolve_node_points_for_components<
        'e,
        'p,
        M: ChartMetric,
        I: IntoIterator<Item = NodeId>,
    >(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &'e embedding::Embedding<'p>,
        nodes: I,
        declared_axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
        mut components: Option<ComponentRequests>,
    ) -> Result<ResolvedNodePoints<'e, 'p>> {
        if !declared_axes.has_z() && !declared_axes.has_m() {
            return Ok(ResolvedNodePoints::from_embedding(embedding, None));
        }
        let mut nodes = nodes.into_iter().peekable();
        if nodes.peek().is_none() {
            return Ok(ResolvedNodePoints::from_embedding(embedding, None));
        }
        let mut by_node = vec![None; partition.node_count()];
        self.resolve_node_points_into(
            partition,
            embedding,
            nodes,
            declared_axes,
            context,
            source_scope,
            &mut by_node,
            components.as_mut(),
        )?;
        let mut result = ResolvedNodePoints::from_embedding(embedding, Some(by_node));
        result.components = components;
        Ok(result)
    }

    /// Evaluate explicit original requests only for selected, certified sites.
    /// Drawn coordinates do not furnish source parameters on this path.
    pub(super) fn resolve_certified_grid_fields<'e, 'p, M: ChartMetric>(
        &self,
        embedding: &'e embedding::Embedding<'p>,
        nodes: impl IntoIterator<Item = NodeId>,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        mut components: Option<ComponentRequests>,
        requests: &[Vec<super::RootRequest>],
    ) -> Result<ResolvedNodePoints<'e, 'p>> {
        use super::{
            RequestRowInput, RootCatalog as _, RootEvaluationContext, RootEvaluationStates,
        };
        let selected = nodes.into_iter().collect::<Vec<_>>();
        let rows = selected
            .iter()
            .map(|node| {
                let uses = requests.get(node.0 as usize).ok_or_else(|| {
                    GeometryErrorKind::message("certified grid site lacks a field row")
                })?;
                if let Some((demand, first_row_only)) =
                    components.as_mut().and_then(|c| c.point_demand_mut(*node))
                {
                    for request in uses {
                        if let Some(fields) = self.source_catalog.original_non_areal_axes(
                            self.source_catalog.source_record(request.root()),
                            first_row_only,
                        ) {
                            *demand = demand.union(fields.intersection(axes));
                        }
                    }
                }
                Ok(RequestRowInput {
                    axes,
                    requests: uses.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut states = RootEvaluationStates::default();
        let values =
            RootEvaluationContext::new(&self.source_catalog, context.metric_access(), &mut states)
                .resolve_rows(&rows, &mut Unmetered)?;
        let mut by_node = vec![None; requests.len()];
        for (node, value) in selected.into_iter().zip(values) {
            if let Some(target) = by_node.get_mut(node.0 as usize) {
                *target = Some((ZOrdinate(value.z_value()), MOrdinate(value.m_value())));
            }
        }
        let mut resolved = ResolvedNodePoints::from_embedding(embedding, Some(by_node));
        resolved.components = components;
        Ok(resolved)
    }

    fn resolve_node_points_into<M: ChartMetric, I: IntoIterator<Item = NodeId>>(
        &self,
        partition: &ExactPartition<'_>,
        embedding: &embedding::Embedding<'_>,
        nodes: I,
        declared_axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
        by_node: &mut [ResolvedNodeOrdinates],
        mut requested: Option<&mut ComponentRequests>,
    ) -> Result<()> {
        if !declared_axes.has_z() && !declared_axes.has_m() {
            return Ok(());
        }
        debug_assert_eq!(by_node.len(), partition.node_count());
        let mut scratch = SourceRecordScratch::new(self, partition, declared_axes);
        for node in nodes {
            let ordinates = by_node.get_mut(node.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("exact overlay output references an unknown node".into())
            })?;
            if ordinates.is_none() {
                *ordinates = Some(self.resolve_node_ordinates(
                    partition,
                    embedding,
                    node,
                    declared_axes,
                    context,
                    source_scope,
                    &mut scratch,
                )?);
                if let Some((requested, first_row_only)) =
                    requested.as_mut().and_then(|c| c.point_demand_mut(node))
                {
                    *requested = scratch
                        .values
                        .iter()
                        .fold(CoordinateAxes::XY, |axes, value| {
                            axes.union(
                                self.source_catalog
                                    .original_non_areal_axes(value.id.record, first_row_only)
                                    .unwrap_or(CoordinateAxes::XY)
                                    .intersection(declared_axes),
                            )
                        });
                }
            }
        }
        Ok(())
    }
}
