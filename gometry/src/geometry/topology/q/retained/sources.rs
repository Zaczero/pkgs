//! Original-root sampling on native quotient sites.
//!
//! Contributor incidence includes collapsed atoms and original endpoint images.
//! Requests group conditioning fragments by original edge, then project once
//! over their combined eligibility intervals. Chart-bank geometry stays with
//! each actual routed contributor; original coordinates supply attributes only.

use std::cmp::Ordering;

use super::bindings::{InputParameter, RetainedQSourceBinding};
use super::{ChartSpan, ExactGeographicTopology, ExactRational, QPortId, Result, RetainedQDrawing};
use crate::geometry::ordinates::{
    RequestRowInput, RootId, RootRequest, SourceParameterUncertainty,
};
use crate::geometry::topology::exact::SourceEdgeId;
use crate::geometry::topology::q::QSpanOwner;
use crate::work::Work;

/// One routed atom occurrence at a physical node, retaining its own chart bank.
struct Contribution {
    node: u32,
    edge: SourceEdgeId,
    atom: usize,
    input: usize,
    owner: usize,
}

impl Contribution {
    /// The original span and directed owner behind this actual routed use.
    #[expect(
        clippy::indexing_slicing,
        reason = "the contribution was enumerated from this original span's owner roster"
    )]
    fn source_use<'a>(
        &self,
        drawing: &RetainedQDrawing,
        topology: &'a ExactGeographicTopology,
    ) -> (&'a ChartSpan, &'a QSpanOwner) {
        let span = topology.q.span_at(drawing.original_span(self.input));
        (span, &span.owners[self.owner])
    }

    /// Compose original source eligibility with this routed contributor's actual bank.
    fn binding<'a>(
        &self,
        drawing: &'a RetainedQDrawing,
        topology: &'a ExactGeographicTopology,
    ) -> RetainedQSourceBinding<'a> {
        let (_, owner) = self.source_use(drawing, topology);
        RetainedQSourceBinding::new(drawing, owner, self.input, self.atom, false)
    }
}

/// Use the native-node and original-recipient ordering of any contributor bank.
/// Unscoped requests retain all original rows in their existing order.
fn recipient_uses<T>(
    ordered: &[T],
    node: u32,
    row: Option<usize>,
    node_of: impl Fn(&T) -> u32,
    row_of: impl Fn(&T) -> usize,
) -> &[T] {
    // The all-row path never resolves original row IDs. Scoped lookups
    // only resolve them for candidates in the requested physical node.
    let compare = |item: &T| {
        node_of(item)
            .cmp(&node)
            .then_with(|| row.map_or(Ordering::Equal, |row| row_of(item).cmp(&row)))
    };
    let first = ordered.partition_point(|item| compare(item).is_lt());
    let (_, tail) = ordered.split_at(first);
    let count = tail.partition_point(|item| compare(item).is_le());
    tail.split_at(count).0
}

impl RetainedQDrawing {
    /// Resolve only live physical sites, with recipient-owned source eligibility.
    ///
    /// Each site is `(physical node, declared axes, recipient row)`; `None`
    /// selects aggregate attribution. Returned rows follow that order. Batch
    /// all recipients so contributor incidence is built once for the operation.
    /// Native coordinate spelling remains port specific.
    pub(in crate::geometry::topology) fn source_requests(
        &self,
        topology: &ExactGeographicTopology,
        sites: &[(u32, crate::geometry::CoordinateAxes, Option<usize>)],
        work: &mut impl Work,
    ) -> Result<Vec<RequestRowInput>> {
        let mut contributions = Vec::new();
        for (atom, record) in self.graph.atoms.iter().enumerate() {
            for retained in self.original_uses(atom) {
                let original = topology.q.span_at(self.original_span(retained.input));
                for (owner, source) in original.owners.iter().enumerate() {
                    for node in record
                        .ends
                        .map(|port| self.cells.port(QPortId(port)).node.0)
                    {
                        work.charge_into_error(1)?;
                        contributions.push(Contribution {
                            node,
                            edge: source.source_edge,
                            atom,
                            input: retained.input,
                            owner,
                        });
                    }
                }
            }
        }
        let edge_row = |edge: SourceEdgeId| topology.sources.active_edge(edge).row.0 as usize;
        let contribution_key = |item: &Contribution| (item.node, edge_row(item.edge));
        contributions.sort_unstable_by_key(|item| {
            (
                contribution_key(item),
                item.edge,
                item.atom,
                item.input,
                item.owner,
            )
        });
        contributions
            .dedup_by_key(|item| (item.node, item.edge, item.atom, item.input, item.owner));
        let mut endpoints = Vec::with_capacity(topology.sources.edges.len().saturating_mul(2));
        for edge in &topology.sources.edges {
            for (end, port) in [false, true]
                .into_iter()
                .zip(self.cells.source_edge_endpoints(edge.id))
            {
                endpoints.push((self.cells.port(port).node.0, edge.id, end));
            }
        }
        let endpoint_key = |&(node, edge, _): &(u32, SourceEdgeId, bool)| (node, edge_row(edge));
        endpoints.sort_unstable_by_key(|item @ &(_, edge, end)| (endpoint_key(item), edge, end));
        let catalog = &topology.sources.source_catalog;
        let mut points = catalog
            .points
            .iter()
            .enumerate()
            .map(|(source, _)| (self.cells.source_point_bank(source).node.0, source))
            .collect::<Vec<_>>();
        let point_key =
            |&(node, source): &(u32, usize)| (node, catalog.admitted_point_record(source).row);
        points.sort_unstable_by_key(|item @ &(_, source)| (point_key(item), source));
        let mut rows = Vec::with_capacity(sites.len());
        for &(node, axes, scope) in sites {
            let contributions = recipient_uses(
                &contributions,
                node,
                scope,
                |item| item.node,
                |item| edge_row(item.edge),
            );
            let endpoints = recipient_uses(
                &endpoints,
                node,
                scope,
                |&(node, ..)| node,
                |&(_, edge, _)| edge_row(edge),
            );
            let mut requests = Vec::new();
            // Endpoint-only and zero-length sources may have no routed atom.
            for &(_, edge, end) in endpoints {
                requests.push(RootRequest::new_with_work(
                    RootId::from_index(edge.0),
                    if end {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    },
                    work,
                )?);
            }
            for group in contributions.chunk_by(|a, b| a.edge == b.edge) {
                let [first, ..] = group else {
                    continue;
                };
                let edge = first.edge;
                let row = edge_row(edge);
                if endpoints
                    .binary_search_by_key(&(row, edge), |&(_, edge, _)| (edge_row(edge), edge))
                    .is_ok()
                {
                    continue;
                }
                let mut retained = None;
                let mut ambiguous = false;
                for contribution in group {
                    let binding = contribution.binding(self, topology);
                    match binding.conditioning_parameter(super::QNodeId(node), work)? {
                        InputParameter::Absent => {},
                        InputParameter::Coalesced => ambiguous = true,
                        InputParameter::Retained(parameter) => {
                            if let Some(previous) = &retained {
                                ambiguous |= !parameter.try_cmp_with_work(previous, work)?.is_eq();
                            } else {
                                retained = Some(parameter);
                            }
                        },
                    }
                }
                if let Some(parameter) = retained.filter(|_| !ambiguous) {
                    requests.push(RootRequest::new_with_work(
                        RootId::from_index(edge.0),
                        parameter,
                        work,
                    )?);
                    continue;
                }
                let projection = self.source_projection(topology, node, first, work)?;
                let mut best: Option<(ExactRational, ExactRational)> = None;
                for contribution in group {
                    let binding = contribution.binding(self, topology);
                    let interval = binding.source_interval(work)?;
                    let candidate = if projection.try_cmp_with_work(&interval.start, work)?.is_lt()
                    {
                        interval.start
                    } else if projection.try_cmp_with_work(&interval.end, work)?.is_gt() {
                        interval.end
                    } else {
                        projection.try_clone_with_work(work)?
                    };
                    let distance = candidate.try_subtract_with_work(&projection, work)?;
                    let distance = distance.try_product_with_work(&distance, work)?;
                    let replace = match &best {
                        None => true,
                        Some((old, old_distance)) => {
                            let order = distance.try_cmp_with_work(old_distance, work)?;
                            order.is_lt()
                                || (order.is_eq()
                                    && candidate.try_cmp_with_work(old, work)?.is_lt())
                        },
                    };
                    if replace {
                        best = Some((candidate, distance));
                    }
                }
                requests.push(RootRequest::projected_with_work(
                    RootId::from_index(edge.0),
                    best.expect("an original incident edge has an eligibility interval")
                        .0,
                    SourceParameterUncertainty::Exact,
                    work,
                )?);
            }
            let points = recipient_uses(
                &points,
                node,
                scope,
                |&(node, _)| node,
                |&(_, source)| catalog.admitted_point_record(source).row,
            );
            for &(_, source) in points {
                requests.push(RootRequest::new_with_work(
                    RootId::from_index(
                        u32::try_from(topology.sources.edges.len().wrapping_add(source))
                            .map_err(|_| crate::error::ResourceError::SizeOverflow)?,
                    ),
                    ExactRational::zero(),
                    work,
                )?);
            }
            rows.push(RequestRowInput { axes, requests });
        }
        Ok(rows)
    }

    /// Exact native-chart projection in the contributor's continuous bank.
    fn source_projection(
        &self,
        topology: &ExactGeographicTopology,
        node: u32,
        contribution: &Contribution,
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let (original, owner) = contribution.source_use(self, topology);
        let mut ports = original.ports;
        if owner.reversed {
            ports.reverse();
        }
        let [anchor, end] = ports.map(|port| &topology.q.port(port).point);
        let dx = end.x.try_subtract_with_work(&anchor.x, work)?;
        let dy = end.y.try_subtract_with_work(&anchor.y, work)?;
        let query = self
            .graph
            .atom(contribution.atom)
            .ends
            .into_iter()
            .map(QPortId)
            .find(|&port| self.cells.port(port).node.0 == node)
            .expect("an incident contributor has this physical endpoint");
        let query = &self.cells.port(query).point;
        let qx = query.x.try_subtract_with_work(&anchor.x, work)?;
        let qy = query.y.try_subtract_with_work(&anchor.y, work)?;
        let numerator = qx
            .try_product_with_work(&dx, work)?
            .try_add_with_work(&qy.try_product_with_work(&dy, work)?, work)?;
        let denominator = dx
            .try_product_with_work(&dx, work)?
            .try_add_with_work(&dy.try_product_with_work(&dy, work)?, work)?;
        let local = numerator.try_quotient_with_work(&denominator, work)?;
        let width = owner
            .source_range
            .end
            .try_subtract_with_work(&owner.source_range.start, work)?;
        owner
            .source_range
            .start
            .try_add_with_work(&local.try_product_with_work(&width, work)?, work)
    }
}
