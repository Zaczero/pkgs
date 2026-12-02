//! Quotient identities, source incidences and global-face storage.
//!
//! Raw incidence and source handles remain independent of the occupied-support
//! products retained by the finished quotient.

use super::{
    ChartPole, ExactChartPoint, ExactGeographicChartInventory, ExactRational, ExactSourceRange,
    GeometryErrorKind, GlobalFaceRowLocations, GlobalNodeRowSupport, GlobalSpanRowSupport, Loc,
    NodedExactChart, QCutIndex, QuotientNodeId, Result, SeedFaceGerm, SourceEdgeId,
    SourcePolygonId, SourceRingId, SourceRowId,
};
use crate::collections::csr::CsrRows;
use crate::geometry::graph::DartIncidence;
use crate::geometry::space::Space;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct QPortId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct QNodeId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct ChartSpanId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct QDartId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct QLocalFaceId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct QComponentId(pub u32);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct GlobalFaceId(pub u32);

impl From<GlobalFaceId> for u32 {
    fn from(face: GlobalFaceId) -> Self {
        face.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) struct CutIntervalId(pub u32);

/// Original source lookup identity, owned only by the raw admitted Q.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::geometry::topology) enum QNodeKey {
    /// Node in the original noded source chart.
    Source(QuotientNodeId),
    /// Original cut intersection, identified by its exact latitude.
    Cut(ExactRational),
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology) struct QPort {
    pub id: QPortId,
    pub point: ExactChartPoint,
    pub node: QNodeId,
    pub(in crate::geometry::topology) cut: bool,
}

/// Physical quotient vertex independent of original source lookup identity.
#[derive(Clone, Debug)]
pub(in crate::geometry::topology) struct QNode {
    pub id: QNodeId,
    pub(in crate::geometry::topology) pole: Option<ChartPole>,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology) struct QSpanOwner {
    pub source_edge: SourceEdgeId,
    pub source_range: ExactSourceRange,
    /// The source edge runs opposite `ports[0] -> ports[1]`.
    pub reversed: bool,
    /// Periods from this Q span to the source ring's continuous lift.
    pub lift: i64,
    pub(in crate::geometry::topology::q) ring_transition: Option<RingTransition>,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::geometry::topology::q) struct RingTransition {
    pub(in crate::geometry::topology::q) ring: SourceRingId,
    /// Crossing from the span's left face to its right face changes winding
    /// by this amount.
    pub(in crate::geometry::topology::q) delta: i64,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology) struct ChartSpan {
    pub id: ChartSpanId,
    pub ports: [QPortId; 2],
    pub nodes: [QNodeId; 2],
    pub owners: Box<[QSpanOwner]>,
}

#[derive(Clone, Copy)]
pub(in crate::geometry::topology::q) struct SeamBoundaryOwner {
    pub(in crate::geometry::topology::q) edge: SourceEdgeId,
    pub(in crate::geometry::topology::q) polygon: SourcePolygonId,
    pub(in crate::geometry::topology::q) ring: SourceRingId,
    pub(in crate::geometry::topology::q) hole: bool,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::geometry::topology::q) struct SeamOwnerSide {
    pub(in crate::geometry::topology::q) nodes: [QNodeId; 2],
    pub(in crate::geometry::topology::q) edge: SourceEdgeId,
    pub(in crate::geometry::topology::q) polygon: SourcePolygonId,
    pub(in crate::geometry::topology::q) left_interior: bool,
    pub(in crate::geometry::topology::q) right_interior: bool,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::geometry::topology) struct QDart {
    pub(in crate::geometry::topology) span: ChartSpanId,
    pub(in crate::geometry::topology) from_port: QPortId,
    pub(in crate::geometry::topology) to_port: QPortId,
    pub(in crate::geometry::topology) from_node: QNodeId,
    pub(in crate::geometry::topology) to_node: QNodeId,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::geometry::topology) struct QLocalFace {
    pub(in crate::geometry::topology) component: QComponentId,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct PortCandidate {
    pub(in crate::geometry::topology::q) point: ExactChartPoint,
    pub(in crate::geometry::topology::q) node: QNodeKey,
    pub(in crate::geometry::topology::q) cut: bool,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct SpanOccurrence {
    pub(in crate::geometry::topology::q) start: ExactChartPoint,
    pub(in crate::geometry::topology::q) end: ExactChartPoint,
    pub(in crate::geometry::topology::q) source_edge: SourceEdgeId,
    pub(in crate::geometry::topology::q) source_range: ExactSourceRange,
    pub(in crate::geometry::topology::q) source_forward: bool,
    pub(in crate::geometry::topology::q) lift: i64,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct HostGerm {
    pub(in crate::geometry::topology::q) point: ExactChartPoint,
    pub(in crate::geometry::topology::q) dx: ExactRational,
    pub(in crate::geometry::topology::q) dy: ExactRational,
}

pub(in crate::geometry::topology) struct CutChart {
    pub(in crate::geometry::topology) cut: ExactRational,
    pub(in crate::geometry::topology) cut_east: ExactRational,
    pub(in crate::geometry::topology) ports: Vec<QPort>,
    pub(in crate::geometry::topology) nodes: Vec<QNode>,
    pub(in crate::geometry::topology::q) node_ports: CsrRows<QPortId>,
    pub(in crate::geometry::topology) spans: Vec<ChartSpan>,
    pub(in crate::geometry::topology) source_edge_ports: Vec<[QPortId; 2]>,
    pub(in crate::geometry::topology) source_point_ports: Vec<QPortId>,
}

#[derive(Clone, Copy)]
pub(in crate::geometry::topology) struct QFaceChart<'a> {
    pub(in crate::geometry::topology) cut: &'a ExactRational,
    pub(in crate::geometry::topology) cut_east: &'a ExactRational,
    pub(in crate::geometry::topology) ports: &'a [QPort],
    pub(in crate::geometry::topology) nodes: &'a [QNode],
}

/// Resolve a typed chart port only in the bank that issued its ID.
#[expect(
    clippy::indexing_slicing,
    reason = "a Q port ID admitted for this bank indexes its dense port records"
)]
pub(super) const fn port_record(ports: &[QPort], id: QPortId) -> &QPort {
    &ports[id.0 as usize]
}

/// Resolve a physical vertex independently of its one or more port banks.
#[expect(
    clippy::indexing_slicing,
    reason = "the issuing chart allocates one record per physical node ID"
)]
const fn node_record(nodes: &[QNode], id: QNodeId) -> &QNode {
    &nodes[id.0 as usize]
}

/// Resolve an original point occurrence, not a node or a port-membership offset.
#[expect(
    clippy::indexing_slicing,
    reason = "the construction stores one port per original point in source catalog order"
)]
const fn source_point_bank<'a>(
    ports: &'a [QPort],
    by_point: &[QPortId],
    point: usize,
) -> &'a QPort {
    port_record(ports, by_point[point])
}

impl<'a> QFaceChart<'a> {
    /// Read the physical vertex independently of its literal coordinate bank.
    pub(super) const fn physical_node(self, id: QNodeId) -> &'a QNode {
        node_record(self.nodes, id)
    }

    /// The stored bank of an admitted port in this face chart.
    pub(super) const fn port(self, id: QPortId) -> &'a QPort {
        port_record(self.ports, id)
    }
}

impl CutChart {
    /// The stored bank of an admitted port before rotation is constructed.
    pub(super) fn port(&self, id: QPortId) -> &QPort {
        port_record(&self.ports, id)
    }

    pub(in crate::geometry::topology) fn face_chart(&self) -> QFaceChart<'_> {
        QFaceChart {
            cut: &self.cut,
            cut_east: &self.cut_east,
            ports: &self.ports,
            nodes: &self.nodes,
        }
    }
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct QCutEvent {
    pub(in crate::geometry::topology::q) y: ExactRational,
    pub(in crate::geometry::topology::q) node: QNodeId,
    pub(in crate::geometry::topology::q) component: QComponentId,
    pub(in crate::geometry::topology::q) south_face: QLocalFaceId,
    pub(in crate::geometry::topology::q) north_face: QLocalFaceId,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct QCutInterval {
    pub(in crate::geometry::topology::q) id: CutIntervalId,
    pub(in crate::geometry::topology::q) low: ExactRational,
    pub(in crate::geometry::topology::q) high: ExactRational,
    pub(in crate::geometry::topology::q) low_face: Option<QLocalFaceId>,
    pub(in crate::geometry::topology::q) low_component: Option<QComponentId>,
    pub(in crate::geometry::topology::q) high_face: Option<QLocalFaceId>,
    pub(in crate::geometry::topology::q) high_component: Option<QComponentId>,
}

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct HostRoot {
    pub(in crate::geometry::topology::q) component: QComponentId,
    pub(in crate::geometry::topology::q) face: QLocalFaceId,
    /// An off-cut chart root needs a westward sweep query rather than cut lookup.
    pub(in crate::geometry::topology::q) off_cut: bool,
    pub(in crate::geometry::topology::q) point: ExactChartPoint,
}

/// Cut-root face and host queries sample the same southern side of the event.
pub(in crate::geometry::topology::q) const ROOT_CUT_FACE_SIDE: i8 = -1;

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct HostQuery {
    pub(in crate::geometry::topology::q) component: QComponentId,
    pub(in crate::geometry::topology::q) target: HostQueryTarget,
    pub(in crate::geometry::topology::q) germ: HostGerm,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::geometry::topology::q) enum HostQueryTarget {
    Component(QComponentId),
    IsolatedNode(QNodeId),
}

pub(in crate::geometry::topology::q) struct GlobalFaceTopology {
    pub(in crate::geometry::topology::q) local_to_global: Vec<GlobalFaceId>,
    pub(in crate::geometry::topology::q) span_global_faces: Vec<Option<[GlobalFaceId; 2]>>,
    pub(in crate::geometry::topology::q) component_hosts: Vec<Option<GlobalFaceId>>,
    pub(in crate::geometry::topology::q) cut_interval_faces: Vec<GlobalFaceId>,
    pub(in crate::geometry::topology::q) source_node_faces: Vec<Option<GlobalFaceId>>,
    pub(in crate::geometry::topology::q) source_point_faces: Vec<Option<GlobalFaceId>>,
    pub(in crate::geometry::topology::q) seed_face: Option<GlobalFaceId>,
    pub(in crate::geometry::topology::q) seed_winding: Vec<i64>,
    pub(in crate::geometry::topology::q) count: usize,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) host_status_comparisons: usize,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) host_status_max_height: usize,
}

impl GlobalFaceTopology {
    /// Left and right faces of a span issued by this quotient. Collapsed
    /// spans have no sides, but still own a slot in the topology.
    #[expect(
        clippy::indexing_slicing,
        reason = "global topology publishes one face slot per admitted quotient span"
    )]
    pub(super) fn span_sides(&self, id: ChartSpanId) -> Option<[GlobalFaceId; 2]> {
        self.span_global_faces[id.0 as usize]
    }

    /// Original point occurrence's open host; incident points have no open host.
    #[expect(
        clippy::indexing_slicing,
        reason = "the published point-host column covers the issuing source occurrence census"
    )]
    pub(super) fn source_point_host(&self, ordinal: usize) -> Option<GlobalFaceId> {
        self.source_point_faces[ordinal]
    }
}

pub(in crate::geometry::topology) struct GlobalFaceStructure {
    pub(in crate::geometry::topology) local_to_global: Vec<GlobalFaceId>,
    pub(in crate::geometry::topology) span_global_faces: Vec<Option<[GlobalFaceId; 2]>>,
    pub(in crate::geometry::topology) component_hosts: Vec<Option<GlobalFaceId>>,
    pub(in crate::geometry::topology) cut_interval_faces: Vec<GlobalFaceId>,
    pub(in crate::geometry::topology) source_node_faces: Vec<Option<GlobalFaceId>>,
    pub(in crate::geometry::topology) count: usize,
    pub(in crate::geometry::topology::q) seed: Option<SeedFaceGerm>,
    pub(in crate::geometry::topology::q) seed_ray_spans: Vec<SeedRaySpan>,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) host_status_comparisons: usize,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) host_status_max_height: usize,
}

impl GlobalFaceStructure {
    /// Open host of an isolated node in this drawing, not of a port occurrence.
    #[expect(
        clippy::indexing_slicing,
        reason = "global topology publishes one host slot per physical node"
    )]
    pub(super) fn source_node_host(&self, id: QNodeId) -> Option<GlobalFaceId> {
        self.source_node_faces[id.0 as usize]
    }

    /// Sewn face containing the local face in the issuing quotient rotation.
    #[expect(
        clippy::indexing_slicing,
        reason = "sewing projects every admitted local face into the global domain"
    )]
    pub(super) fn sewn_face(&self, local: QLocalFaceId) -> GlobalFaceId {
        self.local_to_global[local.0 as usize]
    }
}

#[derive(Clone, Copy)]
pub(in crate::geometry::topology::q) struct SeedRaySpan {
    pub(in crate::geometry::topology::q) span: usize,
    pub(in crate::geometry::topology::q) multiplier: i64,
}

pub(in crate::geometry::topology) struct QuotientFaces {
    pub(in crate::geometry::topology::q) cut: ExactRational,
    pub(in crate::geometry::topology::q) cut_east: ExactRational,
    pub(in crate::geometry::topology::q) ports: Vec<QPort>,
    pub(in crate::geometry::topology::q) nodes: Vec<QNode>,
    pub(in crate::geometry::topology::q) node_ports: CsrRows<QPortId>,
    pub(in crate::geometry::topology::q) spans: Vec<ChartSpan>,
    pub(in crate::geometry::topology::q) darts: Vec<QDart>,
    pub(in crate::geometry::topology::q) span_darts: Vec<Option<QDartId>>,
    pub(super) fans: DartIncidence<QDartId>,
    pub(in crate::geometry::topology::q) dart_positions: Vec<usize>,
    pub(in crate::geometry::topology::q) dart_faces: Vec<QLocalFaceId>,
    pub(in crate::geometry::topology::q) local_faces: Vec<QLocalFace>,
    pub(in crate::geometry::topology) node_components: Vec<QComponentId>,
    pub(in crate::geometry::topology::q) span_local_faces: Vec<Option<[QLocalFaceId; 2]>>,
    pub(in crate::geometry::topology::q) source_edge_ports: Vec<[QPortId; 2]>,
    pub(in crate::geometry::topology::q) source_point_ports: Vec<QPortId>,
    pub(in crate::geometry::topology::q) cut_index: QCutIndex,
}

/// A span and its incident local faces, in the span's stored orientation.
/// Collapsed spans have no incident face pair.
#[derive(Clone, Copy)]
pub(super) struct QSpanIncidence<'a> {
    pub(super) span: &'a ChartSpan,
    pub(super) faces: Option<[QLocalFaceId; 2]>,
    ports: &'a [QPort],
}

impl<'a> QSpanIncidence<'a> {
    /// Resolve the oriented endpoints in first-port, second-port order.
    pub(super) fn endpoint_ports(self, missing: [&str; 2]) -> Result<[&'a QPort; 2]> {
        let [start, end] = self.span.ports;
        let [first, second] = missing;
        Ok([
            self.ports
                .get(start.0 as usize)
                .ok_or_else(|| GeometryErrorKind::Invalid(first.into()))?,
            self.ports
                .get(end.0 as usize)
                .ok_or_else(|| GeometryErrorKind::Invalid(second.into()))?,
        ])
    }
}

/// Borrow the sorted outgoing rows of one Q rotation.
pub(super) type QNodeFans<'a> = &'a DartIncidence<QDartId>;

/// The paired darts and co-issued outgoing rotation. Positions are local to
/// the dart's own source fan, not global offsets in the departure column.
#[derive(Clone, Copy)]
pub(super) struct QRotation<'a> {
    darts: &'a [QDart],
    fans: QNodeFans<'a>,
    positions: &'a [usize],
}

impl<'a> QRotation<'a> {
    /// Borrow the tables after sorting the fans and recording their positions.
    pub(super) const fn new(
        darts: &'a [QDart],
        fans: QNodeFans<'a>,
        positions: &'a [usize],
    ) -> Self {
        Self {
            darts,
            fans,
            positions,
        }
    }

    /// Endpoints of a forward, noncollapsed span in paired-dart order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the paired dart domain contains two slots per admitted span"
    )]
    pub(super) const fn span_nodes(self, span: usize) -> [u32; 2] {
        let dart = &self.darts[span.wrapping_mul(2)];
        [dart.from_node.0, dart.to_node.0]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "positions and dart endpoints are indexed by the same admitted dart ID"
    )]
    fn departure(self, dart: QDartId) -> (&'a [QDartId], usize) {
        let index = dart.0 as usize;
        (
            self.fans.row(self.darts[index].from_node.0 as usize),
            self.positions[index],
        )
    }

    /// Continue along the same left face by taking the predecessor of the twin.
    /// The construction walk can still diagnose an unexpectedly empty fan.
    pub(super) fn checked_left_successor(self, dart: QDartId) -> Option<QDartId> {
        let (row, position) = self.departure(QDartId(dart.0 ^ 1));
        position
            .checked_sub(1)
            .map_or_else(|| row.last(), |previous| row.get(previous))
            .copied()
    }

    /// Continue around an already-validated left face.
    pub(super) fn left_successor(self, dart: QDartId) -> QDartId {
        self.checked_left_successor(dart)
            .expect("a validated left-face walk has a successor for each dart")
    }

    /// Advance one place around the source node, wrapping at the end.
    pub(super) fn next_departure(self, dart: QDartId) -> QDartId {
        let (row, position) = self.departure(dart);
        row.get(position.wrapping_add(1))
            .or_else(|| row.first())
            .copied()
            .expect("the admitted departure belongs to a nonempty fan")
    }
}

impl ExactGeographicQ {
    /// Original chart span in its admitted ordinal order, including collapsed carriers.
    pub(super) fn span_at(&self, ordinal: usize) -> &ChartSpan {
        span_record(&self.spans, ordinal)
    }

    /// Directed departure in the original, unencoded quotient rotation.
    pub(super) fn dart(&self, id: QDartId) -> &QDart {
        dart_record(&self.darts, id)
    }

    /// Global face on the left after sewing this original quotient's rotation.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted original darts issue local faces in the same sewn map"
    )]
    pub(super) fn sewn_left_face(&self, dart: QDartId) -> GlobalFaceId {
        let local = self.dart_faces[dart.0 as usize];
        self.global_face_of_local[local.0 as usize]
    }

    /// Physical node issued by this source quotient, independent of port banks.
    pub(super) fn physical_node(&self, node: QNodeId) -> &QNode {
        node_record(&self.nodes, node)
    }

    /// Resolve the first bank through this source quotient's own membership.
    pub(super) fn first_node_bank(&self, node: QNodeId) -> &QPort {
        self.port(self.first_node_port(node))
    }

    /// All coordinate-port IDs of a physical node admitted in this quotient.
    pub(super) fn node_port_ids(&self, node: QNodeId) -> &[QPortId] {
        self.node_ports.row(node.0 as usize)
    }

    /// First coordinate spelling in the membership row of an admitted node.
    pub(super) fn first_node_port(&self, node: QNodeId) -> QPortId {
        *self
            .node_port_ids(node)
            .first()
            .expect("an admitted Q node has a port")
    }

    /// The stored bank of an admitted port in the published quotient.
    pub(super) fn port(&self, id: QPortId) -> &QPort {
        port_record(&self.ports, id)
    }

    /// Same cyclic fan rows as the rotation.
    pub(super) fn node_fan(&self, node: usize) -> &[QDartId] {
        self.node_fans().row(node)
    }

    pub(super) const fn node_fans(&self) -> QNodeFans<'_> {
        &self.fans
    }

    pub(super) fn rotation(&self) -> QRotation<'_> {
        QRotation::new(&self.darts, self.node_fans(), &self.dart_positions)
    }
}

/// Read one departure whose ordinal belongs to this rotation.
#[expect(
    clippy::indexing_slicing,
    reason = "the rotation issues each admitted directed departure"
)]
const fn dart_record(darts: &[QDart], id: QDartId) -> &QDart {
    &darts[id.0 as usize]
}

/// Read a chart span, not an ordinal in the paired noncollapsed dart table.
#[expect(
    clippy::indexing_slicing,
    reason = "chart span ordinals address the bank that issued them"
)]
pub(super) const fn span_record(spans: &[ChartSpan], ordinal: usize) -> &ChartSpan {
    &spans[ordinal]
}

/// Directed approach to an admitted span, retaining its geometric dart and
/// its source-owner bundle together.
pub(super) struct QSpanDeparture<'a> {
    /// The oriented traversal into this span.
    pub(super) dart: &'a QDart,
    /// Undirected support and all its directed source uses.
    pub(super) span: &'a ChartSpan,
}

impl QSpanDeparture<'_> {
    /// Whether departure follows the original source clock for this span's use.
    pub(super) fn follows_source(&self, owner: &QSpanOwner) -> bool {
        let [start, _] = self.span.ports;
        (self.dart.from_port == start) != owner.reversed
    }
}

impl QuotientFaces {
    /// Physical vertex in this working rotation, independent of spelling.
    pub(super) fn physical_node(&self, id: QNodeId) -> &QNode {
        node_record(&self.nodes, id)
    }

    /// Literal bank for an original point occurrence in this working drawing.
    pub(super) fn source_point_bank(&self, ordinal: usize) -> &QPort {
        source_point_bank(&self.ports, &self.source_point_ports, ordinal)
    }

    /// Both coordinate-bank spellings of an admitted original edge's endpoints.
    #[expect(
        clippy::indexing_slicing,
        reason = "the issuing source edge census owns the endpoint port rows"
    )]
    pub(super) fn source_edge_endpoints(&self, source: SourceEdgeId) -> [QPortId; 2] {
        self.source_edge_ports[source.0 as usize]
    }

    /// Literal bank of the original start or end of a source edge.
    pub(super) fn source_edge_bank(&self, source: SourceEdgeId, end: bool) -> &QPort {
        let [start, finish] = self.source_edge_endpoints(source);
        self.port(if end { finish } else { start })
    }

    /// Resolve a physical node's membership row within this rotation.
    /// The returned IDs address the coordinate port bank, not the membership offsets.
    pub(super) fn node_port_ids(&self, node: QNodeId) -> Option<&[QPortId]> {
        self.node_ports.get_row(node.0 as usize)
    }

    /// First coordinate spelling of an admitted working node.
    pub(super) fn first_node_port(&self, node: QNodeId) -> QPortId {
        self.node_port_ids(node)
            .and_then(|ports| ports.first())
            .copied()
            .expect("an admitted Q node has a port")
    }

    /// The stored bank of an admitted port in the active face rotation.
    pub(super) fn port(&self, id: QPortId) -> &QPort {
        port_record(&self.ports, id)
    }

    /// Connected component of a physical node in the completed rotation.
    #[expect(
        clippy::indexing_slicing,
        reason = "one component label is issued per physical node by this rotation"
    )]
    pub(super) fn node_component(&self, node: QNodeId) -> QComponentId {
        self.node_components[node.0 as usize]
    }

    /// Local face admitted by this quotient, before components are sewn.
    #[expect(
        clippy::indexing_slicing,
        reason = "local face ordinals address the issuing quotient's face bank"
    )]
    pub(super) fn local_face(&self, id: QLocalFaceId) -> &QLocalFace {
        &self.local_faces[id.0 as usize]
    }

    /// One directed departure in this rotation, not a physical node or port.
    pub(super) fn dart(&self, id: QDartId) -> &QDart {
        dart_record(&self.darts, id)
    }

    /// Local face on the left of a dart issued by this rotation.
    #[expect(
        clippy::indexing_slicing,
        reason = "the rotation issues one left-face label per admitted dart"
    )]
    pub(super) fn dart_local_face(&self, dart: QDartId) -> QLocalFaceId {
        self.dart_faces[dart.0 as usize]
    }

    /// Resolve a chart span issued by the active rotation.
    pub(super) fn span(&self, id: ChartSpanId) -> &ChartSpan {
        self.span_at(id.0 as usize)
    }

    /// Read a stored chart span ordinal, including collapsed carriers.
    pub(super) fn span_at(&self, ordinal: usize) -> &ChartSpan {
        span_record(&self.spans, ordinal)
    }

    /// Resolve a dart and its supporting span in the same rotation.
    pub(super) fn span_departure(&self, id: QDartId) -> QSpanDeparture<'_> {
        let dart = self.dart(id);
        QSpanDeparture {
            dart,
            span: self.span(dart.span),
        }
    }

    pub(super) const fn node_fans(&self) -> QNodeFans<'_> {
        &self.fans
    }

    pub(super) fn rotation(&self) -> QRotation<'_> {
        QRotation::new(&self.darts, self.node_fans(), &self.dart_positions)
    }

    /// Departures from an admitted node in stored cyclic order.
    pub(super) fn node_fan(&self, node: usize) -> &[QDartId] {
        self.node_fans().row(node)
    }

    /// Borrow open global hosts only for nodes without any departures.
    /// Some host products also name incident nodes; those are not isolated.
    pub(super) fn isolated_node_hosts<'a>(
        &'a self,
        faces: &'a GlobalFaceStructure,
    ) -> impl Iterator<Item = (u32, u32)> + 'a {
        let isolation = self.node_fans().isolation();
        debug_assert_eq!(isolation.len(), faces.source_node_faces.len());
        isolation
            .zip(&faces.source_node_faces)
            .enumerate()
            .filter_map(|(node, (isolated, face))| {
                if !isolated {
                    return None;
                }
                Some((
                    u32::try_from(node).expect("admitted Q node"),
                    face.expect("isolated Q node has an open host").0,
                ))
            })
    }

    /// Lend span incidence in dense span order. Rotation emits one face slot
    /// per span, including the collapsed spans.
    pub(super) fn span_incidents(&self) -> impl ExactSizeIterator<Item = QSpanIncidence<'_>> {
        self.spans
            .iter()
            .zip(&self.span_local_faces)
            .map(|(span, &faces)| QSpanIncidence {
                span,
                faces,
                ports: &self.ports,
            })
    }

    /// Resolve a span ordinal retained by a host sweep or other graph traversal.
    pub(super) fn span_incidence(&self, index: usize) -> Option<QSpanIncidence<'_>> {
        Some(QSpanIncidence {
            span: self.spans.get(index)?,
            faces: *self.span_local_faces.get(index)?,
            ports: &self.ports,
        })
    }

    pub(in crate::geometry::topology::q) fn face_chart(&self) -> QFaceChart<'_> {
        QFaceChart {
            cut: &self.cut,
            cut_east: &self.cut_east,
            ports: &self.ports,
            nodes: &self.nodes,
        }
    }
}

/// One exact chart quotient graph. Local faces are sewn globally after the
/// rotation system is complete.
#[derive(Debug)]
pub(in crate::geometry::topology) struct ExactGeographicQ {
    pub cut: ExactRational,
    pub ports: Box<[QPort]>,
    pub nodes: Box<[QNode]>,
    /// Original source lookup identities indexed by raw Q node ID.
    /// Working geometry has no dependency on this source-admission column.
    pub node_keys: Box<[QNodeKey]>,
    pub(super) node_ports: CsrRows<QPortId>,
    pub spans: Box<[ChartSpan]>,
    pub darts: Box<[QDart]>,
    pub span_darts: Box<[Option<QDartId>]>,
    pub(super) fans: DartIncidence<QDartId>,
    pub dart_positions: Box<[usize]>,
    pub dart_faces: Box<[QLocalFaceId]>,
    pub local_faces: Box<[QLocalFace]>,
    pub node_components: Box<[QComponentId]>,
    pub span_local_faces: Box<[Option<[QLocalFaceId; 2]>]>,
    pub source_edge_ports: Box<[[QPortId; 2]]>,
    pub source_point_ports: Box<[QPortId]>,
    pub cut_index: QCutIndex,
    pub component_hosts: Box<[Option<GlobalFaceId>]>,
    pub global_face_of_local: Box<[GlobalFaceId]>,
    pub span_global_faces: Box<[Option<[GlobalFaceId; 2]>]>,
    pub cut_interval_faces: Box<[GlobalFaceId]>,
    pub source_node_faces: Box<[Option<GlobalFaceId>]>,
    pub source_point_faces: Box<[Option<GlobalFaceId>]>,
    pub global_face_count: usize,
    /// Raw incidence remains inspectable when source-region admission fails.
    pub(in crate::geometry::topology::q) support: super::AreaState,
    pub(in crate::geometry::topology::q) span_line_rows: GlobalSpanRowSupport,
    pub(in crate::geometry::topology::q) node_line_boundary_rows: GlobalNodeRowSupport,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) host_status_comparisons: usize,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) host_status_max_height: usize,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) seed_face: Option<GlobalFaceId>,
    #[cfg(test)]
    pub(in crate::geometry::topology::q) seed_winding: Box<[i64]>,
}

/// One admitted source inventory and the exact chart/Q derived from it.
#[derive(Debug)]
pub(crate) struct ExactGeographicTopology {
    pub(in crate::geometry::topology) sources: ExactGeographicChartInventory,
    pub(in crate::geometry::topology) chart: NodedExactChart,
    pub(in crate::geometry::topology) q: ExactGeographicQ,
    pub(in crate::geometry) publication_frame: Space,
    /// Immutable spent state after source construction, before native growth.
    /// Consumers fork this state, never a fresh empty operation account.
    pub(in crate::geometry::topology::q) construction_budget: crate::geometry::ExpansionBudget,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExactGeographicPointLocation {
    /// Location in the complete geometry, including line and point support.
    pub(crate) geometry: Loc,
    /// Location in the filled polygonal support alone.
    pub(crate) area: Loc,
}

pub(in crate::geometry::topology) struct QRowLocations<'a> {
    pub(in crate::geometry::topology::q) topology: &'a ExactGeographicTopology,
    /// Support admitted once when the row-location view is acquired.
    pub(in crate::geometry::topology::q) support: &'a GlobalFaceRowLocations,
    pub(in crate::geometry::topology::q) row: SourceRowId,
}

pub(in crate::geometry::topology::q) const fn point_heap_bytes(point: &ExactChartPoint) -> usize {
    point.heap_bytes()
}

pub(in crate::geometry::topology::q) const fn rational_heap_bytes(value: &ExactRational) -> usize {
    super::super::exact::rational_heap_bytes(value)
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "both exact parameters are part of one owned source-range record"
)]
pub(in crate::geometry::topology::q) const fn source_range_heap_bytes(
    range: &ExactSourceRange,
) -> usize {
    rational_heap_bytes(&range.start) + rational_heap_bytes(&range.end)
}
