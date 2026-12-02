//! Shared publication of an oriented spherical cell network.
//!
//! The producer owns ideal events, canonical source sites and dual incidence.
//! This owner admits all recipient boundaries, the optional clip and site
//! probes in one native arrangement. Qualification precedes clipped selection;
//! publication never overlays cells independently or repairs a rejected dual.

use super::cells::SphericalCells;
use super::support::RowSupport;
use crate::error::Result;
use crate::geometry::coverage::validate_polygonal_rows;
use crate::geometry::graph::{
    ArealLayout, CellTopology as _, SelectedLayout, forward_dart, selected_lines,
};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, GeometryKind, Loc, Point, Polygon, Ring, Shape,
    SourceArcContext, TopologyDomain,
};

mod qualification;
#[cfg(test)]
mod tests;

/// One directed non-antipodal piece of a producer's shared spherical boundary.
///
/// Vertex IDs refer to the shared event/waypoint table. `recipients[0]` owns
/// the left side, `recipients[1]` the right; indices refer to the supplied
/// canonical sites in output order. Split a directed semicircle at its retained
/// waypoint before passing pieces. Distinct curves retain distinct piece IDs.
pub(crate) struct SphericalDiagramPiece {
    /// Shared event/waypoint IDs, in this piece's forward traversal order.
    pub(crate) vertices: [usize; 2],
    /// Recipient rows on the forward piece's physical left and right.
    pub(crate) recipients: [usize; 2],
}

/// An original cell-ring edge's directed use of one supplied piece.
#[derive(Clone, Copy)]
struct PieceUse {
    piece: usize,
    forward: bool,
}

impl PieceUse {
    /// Endpoints in this enrolled recipient's directed piece order.
    #[expect(
        clippy::indexing_slicing,
        reason = "directed uses carry IDs issued by this admitted piece inventory"
    )]
    const fn vertices(self, pieces: &[SphericalDiagramPiece]) -> [usize; 2] {
        let mut vertices = pieces[self.piece].vertices;
        if !self.forward {
            vertices.reverse();
        }
        vertices
    }
}

/// Original recipient of an admitted world face in this diagram's scope.
#[expect(
    clippy::indexing_slicing,
    reason = "diagram owner columns use the corresponding world-face census"
)]
const fn face_owner<T: Copy>(owners: &[T], face: u32) -> T {
    owners[face as usize]
}

/// An emitted owner covers this original node through its face or a residual use.
#[expect(
    clippy::indexing_slicing,
    reason = "span and isolated host nodes share this diagram's native census"
)]
fn cover_node(covered: &mut [Vec<usize>], node: u32, owner: usize) {
    covered[node as usize].push(owner);
}

fn invalid(message: &'static str) -> crate::error::Error {
    GeometryErrorKind::Invalid(message.into()).into()
}

/// One admitted spherical Voronoi arrangement shared by cells and interfaces.
///
/// The complete dual (including optional clip and site probes) is qualified
/// before either emission path. Construction has no external effects.
pub(crate) struct SphericalDiagram {
    /// The one encoded arrangement of candidates, clip and site probes.
    cells: SphericalCells,
    /// Unmodified closed membership, including auxiliary operands.
    support: RowSupport,
    /// Qualified pre-clip recipient of every relatively open face.
    owners: Vec<usize>,
    /// Original candidate axes, independent of auxiliary clip/probe rows.
    axes: Vec<CoordinateAxes>,
    /// Auxiliary operand restricting output, never a field donor.
    clip: Option<usize>,
}

impl SphericalDiagram {
    /// Admit an encoded dual without changing its shared incidence, selected
    /// sides, full coverage or strict generator interiors. Non-Full recipients
    /// must have closed boundaries. The clip must already use this spherical
    /// Space. Only recipient records supply fields, not clip vertices or probes.
    /// A failure publishes no output; a caller may try a less refined encoding
    /// of the same dual.
    pub(crate) fn build(
        vertices: &[Point],
        pieces: &[SphericalDiagramPiece],
        sites: &[Point],
        clip: Option<&Shape>,
        domain: TopologyDomain,
    ) -> Result<Option<Self>> {
        if !matches!(domain, TopologyDomain::Spherical(_)) {
            return Err(invalid(
                "spherical diagram publication requires its admitted normal frame",
            ));
        }
        if let Some(clip) = clip {
            validate_polygonal_rows(std::slice::from_ref(&clip))?;
        }
        let (mut operands, uses) = candidate_rows(vertices, pieces, sites.len())?;
        let axes = operands.iter().map(Shape::axes).collect::<Vec<_>>();
        let clip_row = clip.map(|clip| {
            let row = operands.len();
            operands.push(clip.clone());
            row
        });
        let probe_row = operands.len();
        operands.push(Shape::narrow_points(
            CoordinateAxes::XY,
            sites
                .iter()
                .map(|point| Point::new_raw_xy(point.x, point.y))
                .collect(),
        )?);
        let declared_axes = operands
            .iter()
            .fold(CoordinateAxes::XY, |axes, row| axes.union(row.axes()));
        let sources = SourceCatalog::collect(domain, operands.iter(), declared_axes)?;
        drop(operands);
        if sites.is_empty() {
            return Ok(None);
        }
        let mut source_uses = vec![None; sources.edge_count()];
        for path in &sources.paths {
            let SourcePathKind::Ring { polygon, .. } = path.kind else {
                return Err(invalid(
                    "spherical diagram source rows contain a non-ring path",
                ));
            };
            let row = sources.polygon_row(polygon);
            if row < sites.len() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "site rows index the original enrollment of recipient pieces"
                )]
                let uses = &uses[row];
                if path.edges.len() != uses.len() {
                    return Err(invalid(
                        "spherical diagram records lost their declared piece incidence",
                    ));
                }
                for (source, &use_) in path.edges.clone().zip(uses) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the admitted ring path issues an original source-edge range"
                    )]
                    let use_at = &mut source_uses[source];
                    *use_at = Some(use_);
                }
            }
        }
        drop(uses);
        let cells = SphericalCells::build(sources)?;
        let support = cells.row_support(false)?;
        let owners = qualification::qualify(
            &cells,
            &support,
            vertices.len(),
            pieces,
            &source_uses,
            sites.len(),
            probe_row,
        )?;
        drop(source_uses);
        Ok(Some(Self {
            cells,
            support,
            owners,
            axes,
            clip: clip_row,
        }))
    }

    /// Emit clipped recipient rows in site order, including typed empty cells.
    /// No sites produce no rows; a single site owns the unclipped Full surface.
    /// Boundary-only clip intersections retain their lower-dimensional support.
    pub(crate) fn cells<M: ChartMetric>(
        diagram: Option<Self>,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Shape>> {
        let Some(diagram) = diagram else {
            return Ok(Vec::new());
        };
        diagram.emit_cells(context)
    }

    fn emit_cells<M: ChartMetric>(
        &self,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Shape>> {
        let layouts = clipped_layouts(
            &self.cells,
            &self.support,
            &self.owners,
            self.axes.len(),
            self.clip,
        );
        layouts
            .into_iter()
            .zip(self.axes.iter().copied())
            .enumerate()
            .map(|(row, (layout, axes))| {
                let output = self
                    .cells
                    .emit_layout(layout, axes, Some(row), true, context)?;
                Ok(if output.is_empty() {
                    Shape::typed_empty(GeometryKind::Polygon, axes)
                } else {
                    output
                })
            })
            .collect()
    }

    /// Emit shared clipped interfaces, without clip-only outer or hole edges.
    /// Both adjacent open faces must survive clipping. An absent interface
    /// network is an empty MultiLineString.
    pub(crate) fn edges<M: ChartMetric>(
        diagram: Option<Self>,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        let Some(diagram) = diagram else {
            return Ok(Shape::typed_empty(
                GeometryKind::MultiLineString,
                CoordinateAxes::XY,
            ));
        };
        diagram.emit_edges(context)
    }

    fn emit_edges<M: ChartMetric>(&self, context: &SourceArcContext<'_, '_, M>) -> Result<Shape> {
        let axes = self
            .axes
            .iter()
            .fold(CoordinateAxes::XY, |axes, &row| axes.union(row));
        let spans = (0..self.cells.span_count())
            .filter(|&span| {
                let dart = forward_dart(span);
                let left = self.cells.left_face(dart);
                let right = self.cells.left_face(dart ^ 1);
                face_owner(&self.owners, left) != face_owner(&self.owners, right)
                    && self.clip.is_none_or(|clip| {
                        self.support.face(clip, left) && self.support.face(clip, right)
                    })
            })
            .collect::<Vec<_>>();
        if spans.is_empty() {
            return Ok(Shape::typed_empty(GeometryKind::MultiLineString, axes));
        }
        self.cells.emit_layout_filtered(
            SelectedLayout {
                areal: ArealLayout::Empty,
                lines: selected_lines(&self.cells, &spans),
                points: Vec::new(),
            },
            axes,
            |row| row < self.axes.len(),
            true,
            context,
        )
    }
}

/// Serialize the supplied dual without interpreting its rounded geometry.
fn candidate_rows(
    vertices: &[Point],
    pieces: &[SphericalDiagramPiece],
    row_count: usize,
) -> Result<(Vec<Shape>, Vec<Vec<PieceUse>>)> {
    let mut uses = vec![Vec::new(); row_count];
    for (piece, record) in pieces.iter().enumerate() {
        let [left, right] = record.recipients;
        if left >= row_count
            || right >= row_count
            || left == right
            || record.vertices[0] >= vertices.len()
            || record.vertices[1] >= vertices.len()
            || record.vertices[0] == record.vertices[1]
        {
            return Err(invalid(
                "spherical diagram piece has invalid event or recipient identities",
            ));
        }
        for (recipient, forward) in [(left, true), (right, false)] {
            #[expect(
                clippy::indexing_slicing,
                reason = "both recipient rows just passed the original diagram census check"
            )]
            let row = &mut uses[recipient];
            row.push(PieceUse { piece, forward });
        }
    }
    let mut rows = Vec::with_capacity(row_count);
    for row in &mut uses {
        if row.is_empty() && row_count == 1 {
            rows.push(Shape::Polygon(Polygon::full()));
            continue;
        }
        if row.len() < 3 {
            return Err(invalid(
                "spherical diagram recipient needs a closed, non-antipodal piece walk",
            ));
        }
        row.sort_unstable_by_key(|use_| use_.vertices(pieces)[0]);
        if row
            .array_windows()
            .any(|[a, b]| a.vertices(pieces)[0] == b.vertices(pieces)[0])
        {
            return Err(invalid(
                "spherical diagram recipient has multiple departures at one event",
            ));
        }
        let mut ordered = Vec::with_capacity(row.len());
        let mut visited = vec![false; row.len()];
        let mut cursor = 0;
        for _ in 0..row.len() {
            #[expect(
                clippy::indexing_slicing,
                reason = "the walk cursor is either the first entry or a search hit in this same recipient row"
            )]
            let (seen, use_) = (&mut visited[cursor], row[cursor]);
            if *seen {
                return Err(invalid(
                    "spherical diagram recipient has disconnected boundary cycles",
                ));
            }
            *seen = true;
            ordered.push(use_);
            let end = use_.vertices(pieces)[1];
            cursor = row
                .binary_search_by_key(&end, |use_| use_.vertices(pieces)[0])
                .map_err(|_| invalid("spherical diagram recipient boundary does not close"))?;
        }
        if cursor != 0 {
            return Err(invalid(
                "spherical diagram recipient boundary does not return to its first event",
            ));
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "each piece was admitted with both endpoints in this original event census"
        )]
        let points = ordered
            .iter()
            .map(|use_| vertices[use_.vertices(pieces)[0]])
            .collect();
        rows.push(Shape::Polygon(Polygon::surface(
            SurfaceRing::new(Ring::closed(points)?, SurfaceSide::Left),
            Vec::new(),
        )));
        *row = ordered;
    }
    Ok((rows, uses))
}

/// Closed intersections over the same face, span and node memberships.
fn clipped_layouts(
    cells: &SphericalCells,
    rows: &RowSupport,
    diagram_owners: &[usize],
    row_count: usize,
    clip: Option<usize>,
) -> Vec<SelectedLayout> {
    let owners = diagram_owners
        .iter()
        .enumerate()
        .map(|(face, &owner)| {
            clip.is_none_or(|clip| rows.face(clip, face as u32))
                .then_some(owner)
        })
        .collect::<Vec<_>>();
    let mut layouts = cells.partition_layouts(&owners, row_count);
    let mut residual = vec![Vec::new(); row_count];
    let mut covered = vec![Vec::new(); cells.node_count()];
    for span in 0..cells.span_count() {
        let dart = forward_dart(span);
        let adjacent = [dart, dart ^ 1].map(|dart| face_owner(&owners, cells.left_face(dart)));
        let nodes = cells.span_nodes(span);
        for owner in adjacent.into_iter().flatten() {
            for node in nodes {
                cover_node(&mut covered, node, owner);
            }
        }
        if clip.is_some_and(|clip| rows.span(clip, span) == Loc::Exterior) {
            continue;
        }
        let membership = rows.span_rows(span);
        for row in rows
            .sets
            .rows(membership.interior)
            .chain(rows.sets.rows(membership.boundary))
        {
            if row < row_count && !adjacent.contains(&Some(row)) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the residual recipient row was just checked against the diagram census"
                )]
                let spans = &mut residual[row];
                spans.push(span);
                for node in nodes {
                    cover_node(&mut covered, node, row);
                }
            }
        }
    }
    for (node, face) in cells.isolated_hosts() {
        if let Some(row) = face_owner(&owners, face) {
            cover_node(&mut covered, node, row);
        }
    }
    for (node, covered) in covered.iter_mut().enumerate() {
        covered.sort_unstable();
        covered.dedup();
        if clip.is_some_and(|clip| rows.node(clip, node) == Loc::Exterior) {
            continue;
        }
        let membership = rows.node_rows(node);
        for row in rows
            .sets
            .rows(membership.interior)
            .chain(rows.sets.rows(membership.boundary))
        {
            if row < row_count && covered.binary_search(&row).is_err() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "isolated recipient rows were checked against the diagram's layout census"
                )]
                let layout = &mut layouts[row];
                layout
                    .points
                    .push(u32::try_from(node).expect("admitted spherical node"));
            }
        }
    }
    for (layout, spans) in layouts.iter_mut().zip(residual) {
        layout.lines = selected_lines(cells, &spans);
    }
    layouts
}
