use std::cell::Cell;
use std::ops::Range;

use super::{
    AreaLocationCells, ExactDyadic, PointArena, PointKey, RingKind, RootMetricState, Segment,
    SegmentProvenance, SegmentSource, XY, embedding,
};
use crate::geometry::sources::{OriginalSourceVertex, SourceCatalog};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(in crate::geometry) struct NodeId(pub u32);

/// What a node is: a stored endpoint, or the crossing of two unique segments'
/// carriers, whose exact homogeneous point is built only for a comparison its
/// rounded coordinates cannot decide.
#[derive(Debug)]
pub(in crate::geometry) enum NodeRecipe {
    Stored,
    Grid([i64; 2]),
    LargeGrid(Box<[ExactDyadic; 2]>),
    Constructed {
        exact: std::cell::OnceCell<Box<[ExactDyadic; 3]>>,
    },
    Crossing {
        segments: [u32; 2],
        exact: std::cell::OnceCell<Box<[ExactDyadic; 3]>>,
    },
    /// Orthogonal horizontal-by-vertical crossing whose exact mathematical
    /// intersection is already an exact binary64 pair in `PointArena::rounded`.
    ExactCrossing {
        segments: [u32; 2],
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry) struct ExactSpan {
    pub start: NodeId,
    pub end: NodeId,
    pub unique: u32,
}

#[derive(Debug)]
pub(in crate::geometry) struct ExactMetricNode {
    pub(super) points: crate::geometry::ExactLocationPoints,
    pub(super) node: u32,
}

impl ExactMetricNode {
    /// Original partition node identity for source-ordinate resolution.
    pub(in crate::geometry) const fn node_id(&self) -> NodeId {
        NodeId(self.node)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the node ordinal is admitted from the same frozen exact point table this metric handle owns"
    )]
    pub(in crate::geometry) fn homogeneous(&self) -> &[ExactDyadic; 3] {
        &self.points[self.node as usize]
    }
}

#[derive(Debug)]
pub(in crate::geometry) struct ExactMetricSpan {
    /// Span in the same native partition as `area_location_cells`.
    pub native_span: u32,
    pub start: ExactMetricNode,
    pub end: ExactMetricNode,
    pub start_parameter: [ExactDyadic; 2],
    pub end_parameter: [ExactDyadic; 2],
    pub source: Segment,
}

#[derive(Debug)]
pub(in crate::geometry) struct ExactMetricSupport {
    /// Exact node coordinates shared with `area_location_cells`.
    pub exact_points: crate::geometry::ExactLocationPoints,
    pub spans: Vec<ExactMetricSpan>,
    pub points: Vec<ExactMetricNode>,
    pub faces: Vec<Vec<Vec<ExactMetricNode>>>,
    /// Present only when the selected support has positive area.
    pub area_location_cells: Option<AreaLocationCells>,
    /// Partition-span incidence selected by occupied/unoccupied global-face
    /// adjacency. The order is the same as `spans`; lower-dimensional support
    /// hidden by a positive-area face is deliberately absent. Ordinary metric
    /// support leaves this unbuilt.
    pub boundary_spans: Option<Vec<bool>>,
    /// Point incidence parallel to `points`. Positive-area support does not
    /// retain isolated points as a metric boundary target. Ordinary metric
    /// support leaves this unbuilt.
    pub boundary_points: Option<Vec<bool>>,
}

/// One maximal walk over exact spans, cut at an incidence junction or at a
/// change in the caller's ownership class. `nodes` contains the span
/// endpoints in walk order; a cyclic walk repeats its first node at the end.
#[derive(Debug)]
pub(in crate::geometry) struct ExactChainView {
    pub nodes: Vec<NodeId>,
    pub spans: Vec<u32>,
    pub shared: bool,
}

/// Exact incidence views used by coverage consumers. `chain_of_span` maps
/// every partition span to the one chain that owns its simplification
/// decision.
#[derive(Debug)]
pub(in crate::geometry) struct ExactChainViews {
    pub chains: Vec<ExactChainView>,
    pub chain_of_span: Vec<u32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry) struct ExactLineSource {
    pub operand: u32,
    pub reversed: bool,
}

#[derive(Debug)]
pub(in crate::geometry) struct ExactPartition<'a> {
    pub(super) unique: &'a [Segment],
    /// Every node's point, indexed by `NodeId`. A stored node keeps its first
    /// source spelling: `PointKey` canonicalizes signed zero for identity, and
    /// emission must not do the same to an endpoint already in the input.
    pub(super) points: PointArena<'a>,
    pub spans: Vec<ExactSpan>,
    /// Nonzero original carriers credited before canonical span-growth charging.
    /// Retained publication shares that baseline with exact construction.
    pub(super) source_span_baseline: usize,
    pub provenance: SegmentProvenance,
    pub isolated: Vec<NodeId>,
    /// Node ownership in explicit input-point occurrence order, including duplicates.
    pub point_nodes: Vec<NodeId>,
    /// Incident or isolated sites of zero-length source carriers, paired with
    /// every original carrier ordinal. Proper spans keep their own provenance.
    pub point_sources: Vec<(NodeId, u32)>,
    /// Source-ring winding at an interior face adjacent to the rectangle
    /// boundary. Clipped partitions omit outside arcs, so face zero need not
    /// have one source-ring winding; full-ring partitions leave this absent.
    pub(super) winding_seed: Option<(u32, Vec<i64>)>,
    pub(super) ordinate_bindings: Option<OrdinateBindings>,
    pub(super) kept_nodes: KeptNodes,
    pub(super) embedding_domain: embedding::EmbeddingDomain,
}

/// Source carriers through each node, retained only for Z/M interpolation.
#[derive(Debug)]
pub(super) struct OrdinateBindings {
    pub(super) starts: Vec<u32>,
    pub(super) unique: Vec<u32>,
}

/// Which nodes emission keeps as vertices, beyond those selection requires.
#[derive(Debug)]
pub(in crate::geometry) enum KeptNodes {
    /// Only the nodes selection requires.
    Selected,
    /// Every node: coverage, polygonization, and geographic charts preserve source vertices.
    All,
    /// Every node no polygon ring passes through, indexed by node: linework
    /// keeps its vertices whatever else shares the arrangement, while ring
    /// vertices on a straight run dissolve.
    OffRings(Vec<bool>),
}

/// The owner of one original carrier's contribution to the retained drawing.
pub(super) enum SourceCellOwner {
    /// A line contributes directly to its operand row.
    Line(usize),
    /// A ring contributes to its own boundary and residual-support record.
    Ring(usize),
}

impl SourceCellOwner {
    fn for_occurrence<F: FnOnce() -> u32>(ring: Option<u32>, operand: F) -> Self {
        ring.map_or_else(
            || Self::Line(operand() as usize),
            |ring| Self::Ring(ring as usize),
        )
    }
}

/// Fallible Cartesian source inventory shared by overlay, relation, clipping,
/// repair, and raw linework consumers.
///
/// The inventory is deliberately source-oriented: independently stored
/// duplicate/reversed segment occurrences remain in `source_*` until the exact
/// partition has attributed them to one unique edge. Ring identity and operand
/// identity therefore stay available for winding and set-operation selection.
pub(in crate::geometry) struct ExactSourceInventory {
    pub(super) source_segments: Vec<Segment>,
    pub(super) unique: Vec<Segment>,
    pub(super) provenance: SegmentProvenance,
    pub(super) source_operands: Vec<u32>,
    pub(super) source_rings: Vec<Option<u32>>,
    pub(super) ring_kinds: Vec<RingKind>,
    pub(super) ring_polygons: Vec<u32>,
    pub(super) ring_holes: Vec<bool>,
    pub(super) polygon_operands: Vec<u32>,
    pub(super) polygon_ring_ranges: Vec<Range<usize>>,
    /// Original records and curves, independent of deduplicated carriers.
    pub(super) source_catalog: SourceCatalog,
    /// Per-edge evaluator state; coordinate and record ownership stays in the catalog.
    pub(super) source_metric_states: Option<Vec<Cell<RootMetricState>>>,
    /// Original record identity parallel to each isolated topology point.
    pub(super) isolated_sources: Vec<OriginalSourceVertex>,
    pub(super) polygon_rings: Vec<Vec<Range<usize>>>,
    pub(super) isolated: Vec<XY>,
    pub(super) isolated_operands: Vec<u32>,
    pub(super) line_boundaries: Vec<(u32, PointKey)>,
}

impl ExactSourceInventory {
    /// Number of admitted original polygon members, including synthetic clip owners.
    pub(super) const fn polygon_count(&self) -> usize {
        self.polygon_operands.len()
    }

    /// Number of enrolled winding/collapsed rings, including raw test loops.
    pub(super) const fn ring_count(&self) -> usize {
        self.ring_kinds.len()
    }

    /// Winding or collapsed-shell role carried by an admitted original ring.
    #[expect(
        clippy::indexing_slicing,
        reason = "the ring roster issues its role and polygon owner together"
    )]
    pub(super) fn ring_kind(&self, ring: usize) -> RingKind {
        self.ring_kinds[ring]
    }

    /// Original operand row of a retained polygon member.
    #[expect(
        clippy::indexing_slicing,
        reason = "member ordinals come from the inventory that enrolled these operands"
    )]
    pub(super) fn polygon_row(&self, polygon: usize) -> usize {
        self.polygon_operands[polygon] as usize
    }

    /// Recorded polygon ordinal of an admitted ring. A grid clip may use a
    /// synthetic owner; the caller still decides whether it is a recipient.
    #[expect(
        clippy::indexing_slicing,
        reason = "the inventory's ring columns publish one polygon ordinal per ring"
    )]
    pub(super) fn polygon_for_ring(&self, ring: usize) -> u32 {
        self.ring_polygons[ring]
    }

    /// Original ring uses of one polygon member on an admitted boundary atom.
    /// Preserve occurrence order and direction; exclude coincident independent owners.
    #[expect(
        clippy::indexing_slicing,
        reason = "partition provenance names the original carrier rows of this inventory"
    )]
    pub(super) fn member_ring_uses<'a>(
        &'a self,
        owners: &'a [SegmentSource],
        polygon: usize,
    ) -> impl Iterator<Item = (usize, bool)> + 'a {
        owners.iter().filter_map(move |&(root, reversed)| {
            let ring = self.source_rings[root as usize]? as usize;
            (self.polygon_for_ring(ring) as usize == polygon).then_some((ring, reversed))
        })
    }

    /// Operand of an original carrier issued by this exact inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "retained provenance names original carrier ordinals in this operand column"
    )]
    pub(super) fn source_operand(&self, source: usize) -> u32 {
        self.source_operands[source]
    }

    /// Retained cell owner of an admitted original carrier occurrence.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original carrier ordinal indexes its enrolled ring and operand columns"
    )]
    pub(super) fn cell_owner(&self, root: usize) -> SourceCellOwner {
        SourceCellOwner::for_occurrence(self.source_rings[root], || self.source_operand(root))
    }

    /// Original polygon containing an admitted source segment. A line use has
    /// no polygon even when another source owns the same geometric carrier.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original segment pool publishes one optional ring per source ordinal"
    )]
    pub(super) fn polygon_for_edge(&self, root: usize) -> Option<usize> {
        self.source_rings[root].map(|ring| self.polygon_for_ring(ring as usize) as usize)
    }

    /// Transfer original records and field ownership to a retained metric scope.
    pub(in crate::geometry) fn into_source_catalog(self) -> SourceCatalog {
        self.source_catalog
    }
}

/// Exact source components before partition deduplication.
///
/// Occurrence-preserving ingress keeps every component occurrence, including
/// members reached through shared collection owners; set ingress can fold
/// repeated shared owners before they enter this buffer.
pub(in crate::geometry) struct StagedExactSources {
    pub(super) segments: Vec<Segment>,
    pub(super) source_catalog: SourceCatalog,
    pub(super) source_metric_states: Option<Vec<Cell<RootMetricState>>>,
    pub(super) isolated_sources: Vec<OriginalSourceVertex>,
    /// Source endpoint Z/M values are unnecessary for XY-only consumers.
    pub(super) xy_only: bool,
    pub(super) source_operands: Vec<u32>,
    pub(super) source_rings: Vec<Option<u32>>,
    pub(super) ring_kinds: Vec<RingKind>,
    pub(super) ring_polygons: Vec<u32>,
    pub(super) ring_holes: Vec<bool>,
    pub(super) polygon_operands: Vec<u32>,
    pub(super) polygon_ring_ranges: Vec<Range<usize>>,
    pub(super) polygon_rings: Vec<Vec<Range<usize>>>,
    pub(super) isolated: Vec<XY>,
    pub(super) isolated_operands: Vec<u32>,
    pub(super) line_boundaries: Vec<(u32, PointKey)>,
    pub(super) relation_components: Option<Box<RelationComponents>>,
}

#[derive(Default)]
pub(super) struct RelationComponents {
    pub(super) components: Vec<StagedSourceComponent>,
    pub(super) source_order: Vec<StagedRelationItem>,
}

/// A source line or ring and the contiguous pool segment range it contributed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::geometry) struct StagedSourceComponent {
    pub(in crate::geometry) operand: u32,
    pub(in crate::geometry) segments: Range<usize>,
    pub(in crate::geometry) ring: Option<u32>,
    pub(in crate::geometry) ring_kind: Option<RingKind>,
    pub(in crate::geometry) has_nonzero_segment: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::geometry) enum StagedRelationItem {
    Component(usize),
    Isolated(usize),
}
