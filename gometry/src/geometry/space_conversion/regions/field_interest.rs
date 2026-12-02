//! Original polygon field linework absent from the selected fill boundary.
//!
//! Interests name actual source-use spans after restriction/sewing. They add no
//! occupied support or surviving member; the common final grid owns liveness.
//! The existing mapper samples their geometry and the original resolver owns
//! every resulting field request.

use std::collections::BTreeSet;

use super::accounts::RegionAccounts;
use super::{MappedAssignment, MappedRegionState, RegionMapping, RegionReference, RegionSource};
use crate::error::{ResourceError, Result};
use crate::geometry::graph::{ArealLayout, SelectedLayout, try_forward_dart};
use crate::geometry::ordinates::RequestRowInput;
use crate::geometry::sources::SourcePathKind;

/// The actual consumer's need for independently sampled original field geometry.
///
/// Requested target bounds and the position representation do not select this
/// mode. In particular, an unclipped grid still needs independent eligibility,
/// while a whole-shape conversion must not execute unrelated raw ring endpoints.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::geometry::space_conversion) enum FieldDemand {
    /// Resolve fields at ordinary geometry nodes without adding field geometry.
    NodeAttributes,
    /// Sample absent-from-fill original linework for the common grid field sink.
    GridEligibility,
}

/// One original member's independent eligibility on a canonical source span.
#[derive(Clone, Copy)]
pub(super) struct PolygonFieldSpan {
    /// Original catalog member, unchanged across restricted/banked pieces.
    pub(super) polygon: usize,
    /// Canonical span of this SAME source view, never a mapped chord.
    pub(super) span: usize,
}

/// A genuine point restriction or collapsed original edge with no native span.
#[derive(Clone, Copy)]
pub(super) struct PolygonFieldPoint {
    /// Original member, retained even if this restricted piece has no area.
    pub(super) polygon: usize,
    /// Actual native source node carrying the member's original-root requests.
    pub(super) node: u32,
}

/// Sparse source-only field interest, independently of selected filled support.
#[derive(Default)]
pub(super) struct PolygonFieldInterest {
    /// Independent native spans, ordered by their original recipient row.
    pub(super) spans: Vec<PolygonFieldSpan>,
    /// Original point restrictions not already supplied by those spans or fill paths.
    pub(super) points: Vec<PolygonFieldPoint>,
}

impl PolygonFieldInterest {
    /// Whether this source view needs any independent field-only image.
    pub(super) const fn is_empty(&self) -> bool {
        self.spans.is_empty() && self.points.is_empty()
    }

    /// Derive missing original-Z interest from the same source and member layouts.
    ///
    /// A member's selected boundary already supplies all of its incident roots.
    /// Only independent absent-from-fill linework gets another eligibility path.
    /// Empty/line-only pieces are not erased here: their same original member
    /// can retain area in another contributing piece of the final publication.
    pub(super) fn build(
        source: &impl RegionSource,
        polygons: &[SelectedLayout],
        nodes: &[u32],
        requests: &[RequestRowInput],
        demand: FieldDemand,
    ) -> Result<Self> {
        if demand == FieldDemand::NodeAttributes || !requests.iter().any(|row| row.axes.has_z()) {
            return Ok(Self::default());
        }
        let catalog = source.source_catalog();
        let mut donating_members = catalog.paths.iter().filter_map(|path| {
            let SourcePathKind::Ring { polygon, .. } = path.kind else {
                return None;
            };
            path.coordinates.axes().has_z().then_some(polygon)
        });
        let Some(first) = donating_members.next() else {
            return Ok(Self::default());
        };
        let mut z_members = vec![false; catalog.polygons.len()];
        for polygon in std::iter::once(first).chain(donating_members) {
            #[expect(
                clippy::indexing_slicing,
                reason = "source ring paths name polygons in the original member census"
            )]
            let member = &mut z_members[polygon];
            *member = true;
        }
        let mut represented = BTreeSet::new();
        let mut represented_points = BTreeSet::new();
        debug_assert_eq!(
            polygons.len(),
            z_members.len(),
            "layout rows use their original member order"
        );
        for (polygon, (layout, &has_z)) in polygons.iter().zip(&z_members).enumerate() {
            if has_z && let ArealLayout::Boundaries(walks) = &layout.areal {
                for (_, walk) in walks {
                    represented.extend(
                        walk.darts()
                            .iter()
                            .map(|dart| ((dart / 2) as usize, polygon)),
                    );
                    represented_points.extend(walk.nodes(source).map(|node| (node, polygon)));
                }
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "root-to-polygon resolution returns members of this same original census"
        )]
        let member_has_z = |polygon: usize| z_members[polygon];
        let mut spans = Vec::new();
        let mut members = Vec::new();
        for span in 0..source.span_count() {
            let dart = try_forward_dart(span)?;
            if source.proof_only_span(dart) {
                continue;
            }
            members.clear();
            for (root, _) in source.source_intervals(dart)? {
                if let Some(polygon) = catalog.source_polygon(root)
                    && member_has_z(polygon)
                    && !represented.contains(&(span, polygon))
                {
                    members.push(polygon);
                }
            }
            members.sort_unstable();
            members.dedup();
            if !members.is_empty() {
                let endpoints = source.span_nodes(span);
                spans.reserve(members.len());
                for &polygon in &members {
                    spans.push(PolygonFieldSpan { polygon, span });
                    represented_points.extend(endpoints.map(|node| (node, polygon)));
                }
            }
        }
        spans.sort_unstable_by_key(|field| {
            (
                catalog.polygon_row(field.polygon),
                field.span,
                field.polygon,
            )
        });
        let mut points = Vec::new();
        for (&node, row) in nodes.iter().zip(requests) {
            members.clear();
            for request in &row.requests {
                if let Some(polygon) = catalog.source_polygon(request.root())
                    && member_has_z(polygon)
                    && !represented_points.contains(&(node, polygon))
                {
                    members.push(polygon);
                }
            }
            members.sort_unstable();
            members.dedup();
            points.extend(
                members
                    .iter()
                    .map(|&polygon| PolygonFieldPoint { polygon, node }),
            );
        }
        points.sort_unstable_by_key(|field| {
            (
                catalog.polygon_row(field.polygon),
                field.node,
                field.polygon,
            )
        });
        Ok(Self { spans, points })
    }

    /// Enroll actual native endpoints before this source view's first execution.
    ///
    /// The common source restriction owner must include field interest before
    /// invoking this transition. It is not permission to map unrestricted raw
    /// endpoints outside the requested image's admitted source corridors.
    pub(super) fn enroll(&self, source: &impl RegionSource, live: &mut Vec<u32>) {
        for field in &self.spans {
            live.extend(source.span_nodes(field.span));
        }
        live.extend(self.points.iter().map(|field| field.node));
    }
}

impl<Coordinates> MappedAssignment<Coordinates> {
    /// Exclude field nominations from native incidence and host constraints.
    ///
    /// Target samples share the mapper's table, but only actual geometry edges
    /// and reference-issued source vertices enter its embedding proof. Compact
    /// both port and physical-node directories together; edge order and stable
    /// source vertex/face IDs remain unchanged for feedback and publication.
    pub(super) fn without_field_nominations(self, reference: &RegionReference) -> Result<Self> {
        let Self {
            ports,
            vertices,
            mut edges,
            intervals,
        } = self;
        let mut required = vec![false; ports.len()];
        for edge in &edges {
            for &port in &edge.ports {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "assignment edges name ports in the exact coordinate census retained here"
                )]
                let needed = &mut required[port as usize];
                *needed = true;
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "physical IDs in the port census index the same assignment's vertex column"
        )]
        let source_vertex = |physical: usize| vertices[physical];
        {
            let mut seen = vec![false; vertices.len()];
            for (port, required) in ports.iter().zip(&mut required) {
                let physical = port.node as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "seen is aligned to the physical vertices named by each admitted port"
                )]
                let visited = &mut seen[physical];
                if !*visited {
                    *visited = true;
                    if source_vertex(physical).is_some_and(|vertex| {
                        reference.cells().signature.vertex_host(vertex).is_some()
                    }) {
                        *required = true;
                    }
                }
            }
        }
        let count = required.iter().filter(|&&required| required).count();
        let mut port_map = Vec::with_capacity(ports.len());
        let mut physical_map = vec![None; vertices.len()];
        let mut geometry_ports = Vec::with_capacity(count);
        let mut geometry_vertices = Vec::with_capacity(count.min(vertices.len()));
        for (port, required) in ports.into_iter().zip(required) {
            if !required {
                port_map.push(None);
                continue;
            }
            let physical = port.node as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "the compaction maps exactly the physical vertices named by retained ports"
            )]
            let slot = &mut physical_map[physical];
            let node = if let Some(node) = *slot {
                node
            } else {
                let node = u32::try_from(geometry_vertices.len())
                    .map_err(|_| ResourceError::SizeOverflow)?;
                geometry_vertices.push(source_vertex(physical));
                *slot = Some(node);
                node
            };
            port_map.push(Some(
                u32::try_from(geometry_ports.len()).map_err(|_| ResourceError::SizeOverflow)?,
            ));
            geometry_ports.push(super::MappedPort {
                point: port.point,
                node,
            });
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "every geometry edge was included in the original port-retention census"
        )]
        let geometry_port = |port: u32| port_map[port as usize].expect("retained geometry port");
        for edge in &mut edges {
            edge.ports = edge.ports.map(geometry_port);
        }
        Ok(Self {
            ports: geometry_ports,
            vertices: geometry_vertices,
            edges,
            intervals,
        })
    }
}

impl<C: RegionSource, G: RegionMapping, Accounts: RegionAccounts>
    MappedRegionState<'_, '_, '_, '_, C, G, Accounts>
{
    /// Prepare field-only spans through the same canonical sampler/image table.
    ///
    /// Source nodes were enrolled before start. Positional refinement then sees
    /// these images through the existing controller and actual recipient costs;
    /// they never enter occupied output walks or become extra polygon rows.
    pub(super) fn prepare_field_interest(
        &mut self,
        fields: &PolygonFieldInterest,
    ) -> Result<(), G::Error> {
        for field in &fields.spans {
            self.ensure_semantic_span(field.span)?;
        }
        Ok(())
    }
}
