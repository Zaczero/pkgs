//! Closed operand-row locations over one canonical model graph.
//!
//! Model owners compose source rings and lower-dimensional support. These
//! columns share one frozen membership arena; boundary indexes are derived
//! access paths for scoring and publication, not another fill authority.
//! Original polygon-member projections use a separate namespace before row union.

use super::row_sets::{RowSet, RowSetBuilder, RowSets};
use super::{CellSelection, CellTopology};
use crate::geometry::{Loc, OverlayOp};

mod boundaries;
pub(in crate::geometry) use boundaries::{
    BoundaryConflict, BoundarySeed, BoundarySupportAttempt, BoundaryTransition,
};
mod polygons;
pub(in crate::geometry) use polygons::{
    OriginalSupport, PolygonCell, PolygonFaces, PolygonMembership, PolygonSupport,
    PolygonSupportBuilder,
};
mod ring_cells;
pub(in crate::geometry) use ring_cells::{RingCellBuilder, RingCellSupport};

/// Add one original operand to a row of an admitted cell support column.
#[expect(
    clippy::indexing_slicing,
    reason = "span and node uses name cells in the column's issuing topology"
)]
pub(in crate::geometry) fn include_cell_row(
    sets: &mut RowSetBuilder,
    support: &mut [RowSet],
    cell: usize,
    row: usize,
) {
    let slot = &mut support[cell];
    *slot = sets.set(*slot, row, true);
}

/// Sparse occupancy of one composed region along an admitted Euler face order.
pub(in crate::geometry) struct OccupancyRuns(Vec<(usize, bool)>);

impl OccupancyRuns {
    pub(in crate::geometry) fn new(initial: bool) -> Self {
        Self(vec![(0, initial)])
    }

    pub(in crate::geometry) fn record(&mut self, position: usize, occupied: bool) {
        if self.0.last().is_some_and(|&(_, value)| value == occupied) {
            return;
        }
        if self.0.last().is_some_and(|&(old, _)| old == position) {
            self.0.pop();
        }
        if self.0.last().is_none_or(|&(_, old)| old != occupied) {
            self.0.push((position, occupied));
        }
    }

    /// Occupancy at a position in the same ascending face order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the initial run at zero is always retained or replaced in place"
    )]
    pub(in crate::geometry) fn contains(&self, position: usize) -> bool {
        let end = self.0.partition_point(|&(start, _)| start <= position);
        self.0[end.wrapping_sub(1)].1
    }
}

/// Disjoint interior and boundary row sets for one relatively open cell.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct CellRows {
    /// Rows whose relative interior contains this cell.
    pub(in crate::geometry) interior: RowSet,
    /// Rows whose boundary contains this cell, disjoint from `interior`.
    pub(in crate::geometry) boundary: RowSet,
}

impl CellRows {
    pub(in crate::geometry) fn location(self, sets: &RowSets, row: usize) -> Loc {
        if sets.contains(self.interior, row) {
            Loc::Interior
        } else if sets.contains(self.boundary, row) {
            Loc::Boundary
        } else {
            Loc::Exterior
        }
    }

    /// Closed support of one admitted row or of the union of all rows.
    pub(super) fn closed(self, sets: &RowSets, row: Option<usize>) -> bool {
        row.map_or_else(
            || sets.count(self.interior) != 0 || sets.count(self.boundary) != 0,
            |row| sets.contains(self.interior, row) || sets.contains(self.boundary, row),
        )
    }
}

/// One closed-support owner for all operand rows in the admitted graph.
pub(in crate::geometry) struct RowSupport {
    /// Frozen membership authority paired with every cell root below.
    pub(in crate::geometry) sets: RowSets,
    /// Occupied relatively open faces, in canonical face order.
    pub(in crate::geometry) faces: Vec<RowSet>,
    /// Relatively open curve locations, in paired-span order.
    pub(in crate::geometry) spans: Vec<CellRows>,
    /// Point locations, in canonical node order.
    pub(in crate::geometry) nodes: Vec<CellRows>,
    /// Actual areal boundary spans, indexed by source row.
    pub(in crate::geometry) boundaries: Vec<Vec<usize>>,
}

/// Borrowed closed membership in one arena, without copying a cell-mask table.
///
/// Model owners resolve feature or polygon IDs to this arena and row before
/// lending it. The optional row denotes the arena's complete union.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct CellSupport<'a> {
    /// The immutable membership arena whose cells the loan names.
    support: &'a RowSupport,
    /// An admitted row of this arena, or its complete union.
    row: Option<usize>,
}

impl CellSupport<'_> {
    /// Occupancy of one relatively open canonical face.
    pub(in crate::geometry) fn face(self, face: u32) -> bool {
        self.face_selected(self.support.face_root(face as usize))
    }

    /// Closed support of one canonical span, including collapsed residuals.
    pub(in crate::geometry) fn span(self, span: usize) -> bool {
        self.support
            .span_rows(span)
            .closed(&self.support.sets, self.row)
    }

    /// Closed support of one canonical site.
    pub(in crate::geometry) fn node(self, node: usize) -> bool {
        self.support
            .node_rows(node)
            .closed(&self.support.sets, self.row)
    }

    fn face_selected(self, root: RowSet) -> bool {
        self.row.map_or_else(
            || self.support.sets.count(root) != 0,
            |row| self.support.sets.contains(root, row),
        )
    }

    /// Materialize this projection when a derived traversal needs owned masks.
    pub(in crate::geometry) fn selection(self) -> CellSelection {
        let closed = |&cell: &CellRows| cell.closed(&self.support.sets, self.row);
        CellSelection {
            faces: self
                .support
                .faces
                .iter()
                .map(|&root| self.face_selected(root))
                .collect(),
            spans: self.support.spans.iter().map(closed).collect(),
            nodes: self.support.nodes.iter().map(closed).collect(),
        }
    }
}

impl RowSupport {
    /// Membership root of an admitted open canonical face.
    #[expect(
        clippy::indexing_slicing,
        reason = "the owning topology issues these face ordinals"
    )]
    pub(in crate::geometry) fn face_root(&self, face: usize) -> RowSet {
        self.faces[face]
    }

    /// Interior and boundary membership of an admitted span.
    #[expect(
        clippy::indexing_slicing,
        reason = "the owning topology issues these span ordinals"
    )]
    pub(in crate::geometry) fn span_rows(&self, span: usize) -> CellRows {
        self.spans[span]
    }

    /// Interior and boundary membership of an admitted node.
    #[expect(
        clippy::indexing_slicing,
        reason = "the owning topology issues these node ordinals"
    )]
    pub(in crate::geometry) fn node_rows(&self, node: usize) -> CellRows {
        self.nodes[node]
    }

    /// Actual areal boundary spans of one admitted row in this arena.
    #[expect(
        clippy::indexing_slicing,
        reason = "the row comes from the membership arena that owns these boundary columns"
    )]
    pub(in crate::geometry) fn boundary_spans(&self, row: usize) -> &[usize] {
        &self.boundaries[row]
    }

    /// Whether any recipient occupies this relatively open face.
    pub(in crate::geometry) fn any_face(&self, face: u32) -> bool {
        self.scope(None).face(face)
    }

    /// Whether this relatively open span belongs to any recipient's closed support.
    pub(in crate::geometry) fn any_span(&self, span: usize) -> bool {
        self.scope(None).span(span)
    }

    /// Whether this native site belongs to any recipient's closed support.
    pub(in crate::geometry) fn any_node(&self, node: usize) -> bool {
        self.scope(None).node(node)
    }

    /// Lend one admitted arena row, or its complete union, without cell staging.
    pub(in crate::geometry) const fn scope(&self, row: Option<usize>) -> CellSupport<'_> {
        CellSupport { support: self, row }
    }

    /// Close model-owned support and freeze one row arena.
    ///
    /// Genuine collapsed-shell residuals have graph-degree boundary; ordinary
    /// lines supply source endpoint parity separately. Area absorbs lower
    /// dimensions before locations are published.
    pub(in crate::geometry) fn from_parts(
        topology: &impl CellTopology,
        sets: RowSetBuilder,
        faces: Vec<RowSet>,
        lines: impl IntoIterator<Item = RowSet, IntoIter: ExactSizeIterator>,
        residual: Vec<RowSet>,
        loose: Vec<RowSet>,
        line_boundaries: impl Iterator<Item = (u32, usize)>,
    ) -> Self {
        Self::from_parts_with_work(
            topology,
            sets,
            faces,
            lines,
            residual,
            loose,
            line_boundaries,
            &mut crate::work::Unmetered,
        )
        .expect("unmetered row support")
    }

    pub(in crate::geometry) fn from_parts_with_work(
        topology: &impl CellTopology,
        mut sets: RowSetBuilder,
        mut faces: Vec<RowSet>,
        lines: impl IntoIterator<Item = RowSet, IntoIter: ExactSizeIterator>,
        residual: Vec<RowSet>,
        loose: Vec<RowSet>,
        line_boundaries: impl Iterator<Item = (u32, usize)>,
        work: &mut impl crate::work::Work,
    ) -> crate::error::Result<Self> {
        debug_assert_eq!(faces.len(), topology.face_count());
        let lines = lines.into_iter();
        debug_assert_eq!(lines.len(), topology.span_count());
        debug_assert_eq!(residual.len(), topology.span_count());
        debug_assert_eq!(loose.len(), topology.node_count());
        let node_count = topology.node_count();
        let span_count = topology.span_count();
        work.charge_product_into_error(node_count, 2)?;
        work.charge_product_into_error(sets.row_count(), 1)?;
        work.charge_product_into_error(span_count, 1)?;
        if sets.row_count() <= super::row_sets::INLINE_MAX_ROWS {
            let full = super::row_sets::inline_full_mask(sets.row_count());
            let mut degree: Vec<usize> = Vec::new();
            let mut boundaries = vec![Vec::new(); sets.row_count()];
            let mut spans = Vec::with_capacity(span_count);
            #[expect(
                clippy::indexing_slicing,
                reason = "the owning topology issues face IDs in the aligned open-face column"
            )]
            let face_mask = |face: u32| super::row_sets::inline_to_mask(faces[face as usize], full);
            for (span, (source_lines, residual)) in lines.zip(residual).enumerate() {
                work.charge_into_error(1)?;
                let [left, right] = topology.span_faces(span).map(face_mask);
                let src_m = super::row_sets::inline_to_mask(source_lines, full);
                let res_m = super::row_sets::inline_to_mask(residual, full);
                let any = left | right;
                let interior = left & right;
                let boundary = left ^ right;
                let residual_outside = res_m & !any;
                let line = (src_m | res_m) & !any;
                spans.push(CellRows {
                    interior: super::row_sets::inline_from_mask(interior | line, full),
                    boundary: super::row_sets::inline_from_mask(boundary, full),
                });
                if residual_outside != 0 {
                    if degree.is_empty() {
                        degree.resize(node_count, 0);
                    }
                    for node in topology.span_nodes(span) {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "span endpoints are issued by the topology that sizes the degree column"
                        )]
                        {
                            degree[node as usize] ^= residual_outside;
                        }
                    }
                }
                let mut diff = boundary;
                while diff != 0 {
                    let row = diff.trailing_zeros() as usize;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "set bits in boundary are bounded by sets.row_count()"
                    )]
                    boundaries[row].push(span);
                    diff &= diff.wrapping_sub(1);
                }
            }
            for (node, row) in line_boundaries {
                if degree.is_empty() {
                    degree.resize(node_count, 0);
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "source line endpoints name admitted nodes of the owning topology"
                )]
                {
                    degree[node as usize] |= 1_usize << row;
                }
            }
            let mut nodes = Vec::with_capacity(node_count);
            for (node, loose) in loose.into_iter().enumerate() {
                let deg = degree.get(node).copied().unwrap_or(0);
                work.charge_into_error(1)?;
                let mut darts = topology
                    .incident_darts(u32::try_from(node).expect("admitted model node"))
                    .peekable();
                let mut all = darts
                    .peek()
                    .map_or(0_usize, |&dart| face_mask(topology.left_face(dart)));
                let mut any = 0_usize;
                let mut incident = super::row_sets::inline_to_mask(loose, full);
                for dart in darts {
                    let face = face_mask(topology.left_face(dart));
                    all &= face;
                    any |= face;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "incident darts name spans already constructed for this topology"
                    )]
                    let span = spans[(dart / 2) as usize];
                    incident |= super::row_sets::inline_to_mask(span.interior, full)
                        | super::row_sets::inline_to_mask(span.boundary, full);
                }
                let outside = incident & !any;
                let boundary = outside & deg;
                let interior = outside & !deg;
                let areal = any & !all;
                nodes.push(CellRows {
                    interior: super::row_sets::inline_from_mask(all | interior, full),
                    boundary: super::row_sets::inline_from_mask(areal | boundary, full),
                });
            }
            for (host, face) in topology.isolated_hosts() {
                let area = face_mask(face);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "isolated hosts identify nodes in the completed topology column"
                )]
                let node = &mut nodes[host as usize];
                let int_m = super::row_sets::inline_to_mask(node.interior, full) | area;
                let bnd_m = super::row_sets::inline_to_mask(node.boundary, full) & !area;
                node.interior = super::row_sets::inline_from_mask(int_m, full);
                node.boundary = super::row_sets::inline_from_mask(bnd_m, full);
            }
            let (sets, _) = sets.finish_with_work(std::iter::empty(), work)?;
            return Ok(Self {
                sets,
                faces,
                spans,
                nodes,
                boundaries,
            });
        }
        let mut degree = vec![RowSet::EMPTY; node_count];
        let mut boundaries = vec![Vec::new(); sets.row_count()];
        let mut spans = Vec::with_capacity(span_count);
        #[expect(
            clippy::indexing_slicing,
            reason = "the owning topology issues face IDs in the aligned open-face column"
        )]
        let face_root = |face: u32| faces[face as usize];
        for (span, (source_lines, residual)) in lines.zip(residual).enumerate() {
            let [left, right] = topology.span_faces(span).map(face_root);
            let any = sets.union_with_work(left, right, work)?;
            let interior = sets.intersection_with_work(left, right, work)?;
            let boundary = sets.xor_with_work(left, right, work)?;
            let residual_outside = sets.difference_with_work(residual, any, work)?;
            let line = sets.union_with_work(source_lines, residual, work)?;
            let line = sets.difference_with_work(line, any, work)?;
            spans.push(CellRows {
                interior: sets.union_with_work(interior, line, work)?,
                boundary,
            });
            for node in topology.span_nodes(span) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "span endpoints are issued by the topology that sizes the degree column"
                )]
                let root = &mut degree[node as usize];
                *root = sets.xor_with_work(*root, residual_outside, work)?;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the row-set arena issues rows in the admitted boundary column"
            )]
            let append_boundary = |row: usize| boundaries[row].push(span);
            sets.changed_rows_with_work(left, right, append_boundary, work)?;
        }
        for (node, row) in line_boundaries {
            #[expect(
                clippy::indexing_slicing,
                reason = "source line endpoints name admitted nodes of the owning topology"
            )]
            let root = &mut degree[node as usize];
            *root = sets.set_with_work(*root, row, true, work)?;
        }
        let mut nodes = Vec::with_capacity(topology.node_count());
        for (node, (loose, degree)) in loose.into_iter().zip(degree).enumerate() {
            let mut darts = topology
                .incident_darts(u32::try_from(node).expect("admitted model node"))
                .peekable();
            let mut all = darts
                .peek()
                .map_or(RowSet::EMPTY, |&dart| face_root(topology.left_face(dart)));
            let mut any = RowSet::EMPTY;
            let mut incident = loose;
            for dart in darts {
                let face = face_root(topology.left_face(dart));
                all = sets.intersection_with_work(all, face, work)?;
                any = sets.union_with_work(any, face, work)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "incident darts name spans already constructed for this topology"
                )]
                let span = spans[(dart / 2) as usize];
                let support = sets.union_with_work(span.interior, span.boundary, work)?;
                incident = sets.union_with_work(incident, support, work)?;
            }
            let outside = sets.difference_with_work(incident, any, work)?;
            let boundary = sets.intersection_with_work(outside, degree, work)?;
            let interior = sets.difference_with_work(outside, degree, work)?;
            nodes.push(CellRows {
                interior: sets.union_with_work(all, interior, work)?,
                boundary: {
                    let areal = sets.difference_with_work(any, all, work)?;
                    sets.union_with_work(areal, boundary, work)?
                },
            });
        }
        for (host, face) in topology.isolated_hosts() {
            let area = face_root(face);
            #[expect(
                clippy::indexing_slicing,
                reason = "isolated hosts identify nodes in the completed topology column"
            )]
            let node = &mut nodes[host as usize];
            node.interior = sets.union_with_work(node.interior, area, work)?;
            node.boundary = sets.difference_with_work(node.boundary, area, work)?;
        }
        let roots = faces.iter().copied().chain(
            spans
                .iter()
                .chain(&nodes)
                .flat_map(|cell| [cell.interior, cell.boundary]),
        );
        let (sets, remap) = sets.finish_with_work(roots, work)?;
        work.charge_product_into_error(
            faces
                .len()
                .saturating_add(spans.len())
                .saturating_add(nodes.len()),
            1,
        )?;
        for root in &mut faces {
            *root = remap.get(*root);
        }
        for cell in spans.iter_mut().chain(&mut nodes) {
            cell.interior = remap.get(cell.interior);
            cell.boundary = remap.get(cell.boundary);
        }
        Ok(Self {
            sets,
            faces,
            spans,
            nodes,
            boundaries,
        })
    }

    pub(in crate::geometry) fn face(&self, row: usize, face: u32) -> bool {
        self.sets.contains(self.face_root(face as usize), row)
    }

    pub(in crate::geometry) fn span(&self, row: usize, span: usize) -> Loc {
        self.span_rows(span).location(&self.sets, row)
    }

    pub(in crate::geometry) fn node(&self, row: usize, node: usize) -> Loc {
        self.node_rows(node).location(&self.sets, row)
    }
}

impl CellSelection {
    /// One recipient's closed support in an unchanged shared construction.
    ///
    /// Selection changes labels only. Native IDs, contacts, hosts and original
    /// records remain shared with every other recipient in this value.
    pub(in crate::geometry) fn row(rows: &RowSupport, row: usize) -> Self {
        rows.scope(Some(row)).selection()
    }

    /// Boundary-location cells of one row, with no areal interiors selected.
    ///
    /// Areal interfaces become linework. Odd endpoints of residual curves
    /// remain point candidates; the layout owner absorbs those on selected
    /// boundary spans through ordinary downward closure.
    pub(in crate::geometry) fn boundary(rows: &RowSupport, row: usize) -> Self {
        let on_boundary = |cell: &CellRows| rows.sets.contains(cell.boundary, row);
        Self {
            faces: vec![false; rows.faces.len()],
            spans: rows.spans.iter().map(on_boundary).collect(),
            nodes: rows.nodes.iter().map(on_boundary).collect(),
        }
    }

    /// Intersect two admitted rows without selecting unrelated clipping rows.
    ///
    /// Row IDs belong to this support owner. Downward closure remains the
    /// selected-layout owner's operation, after all relatively open cells agree.
    pub(in crate::geometry) fn intersection_pair(rows: &RowSupport, pair: [usize; 2]) -> Self {
        let [left, right] = pair;
        Self {
            faces: (0..rows.faces.len())
                .map(|face| {
                    let face = u32::try_from(face).expect("admitted face");
                    rows.face(left, face) && rows.face(right, face)
                })
                .collect(),
            spans: (0..rows.spans.len())
                .map(|span| {
                    rows.span(left, span) != Loc::Exterior
                        && rows.span(right, span) != Loc::Exterior
                })
                .collect(),
            nodes: (0..rows.nodes.len())
                .map(|node| {
                    rows.node(left, node) != Loc::Exterior
                        && rows.node(right, node) != Loc::Exterior
                })
                .collect(),
        }
    }

    /// Select relatively open cells by one n-ary Boolean rule, closing once later.
    pub(in crate::geometry) fn overlay(rows: &RowSupport, operation: OverlayOp) -> Self {
        Self::overlay_with_work(rows, operation, &mut crate::work::Unmetered)
            .expect("unmetered Boolean selection")
    }

    /// Select original open-cell membership before growing Boolean columns.
    pub(in crate::geometry) fn overlay_with_work(
        rows: &RowSupport,
        operation: OverlayOp,
        work: &mut impl crate::work::Work,
    ) -> crate::error::Result<Self> {
        work.charge_product_into_error(rows.faces.len(), 1)?;
        work.charge_product_into_error(rows.spans.len(), 1)?;
        work.charge_product_into_error(rows.nodes.len(), 1)?;
        let choose = |count, first| operation.select_count(count, first, rows.sets.row_count());
        let cell = |cell: &CellRows| {
            choose(
                rows.sets
                    .count(cell.interior)
                    .wrapping_add(rows.sets.count(cell.boundary)),
                rows.sets.contains(cell.interior, 0) || rows.sets.contains(cell.boundary, 0),
            )
        };
        Ok(Self {
            faces: rows
                .faces
                .iter()
                .map(|&root| choose(rows.sets.count(root), rows.sets.contains(root, 0)))
                .collect(),
            spans: rows.spans.iter().map(cell).collect(),
            nodes: rows.nodes.iter().map(cell).collect(),
        })
    }
}

crate::heapless!(CellRows);

impl crate::HeapSize for RowSupport {
    fn heap_bytes(&self) -> usize {
        self.sets
            .heap_bytes()
            .saturating_add(self.faces.heap_bytes())
            .saturating_add(self.spans.heap_bytes())
            .saturating_add(self.nodes.heap_bytes())
            .saturating_add(self.boundaries.heap_bytes())
    }
}
