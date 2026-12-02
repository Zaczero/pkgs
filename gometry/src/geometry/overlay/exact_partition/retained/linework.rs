//! Polygonization and nesting on the encoded planar incidence.
//!
//! Bounded faces are polygonization recipients. Area construction instead
//! selects even shell-nesting depth; adjacency distance cannot distinguish a
//! nested ring from adjacent faces of overlapping input loops.

use super::{ExactPartition, NodeId, Result, RetainedDrawing};
use crate::geometry::XY;
use crate::geometry::graph::{
    CellTopology as _, dangling_spans, forward_dart, selected_areal_layout,
};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::overlay::exact_partition::ExactSourceInventory;
use crate::geometry::segments::stored_orientation_sign;

/// Per operand, native span IDs and whether each diagnostic closes by repeating its first node.
type DiagnosticSpanRows = Vec<Vec<(usize, bool)>>;

/// Classified native spans per original operand, before coordinate and field publication.
pub(in crate::geometry::overlay::exact_partition) struct PolygonizeDiagnostics {
    /// Edges whose two sides lie on the same non-dangling face.
    pub(in crate::geometry::overlay::exact_partition) cuts: DiagnosticSpanRows,
    /// Open edges removed by the dangling-span traversal.
    pub(in crate::geometry::overlay::exact_partition) dangles: DiagnosticSpanRows,
    /// Coincident source occurrences, published as closed diagnostic paths.
    pub(in crate::geometry::overlay::exact_partition) invalid_rings: DiagnosticSpanRows,
}

impl RetainedDrawing {
    /// Publish each bounded native face, preserving its own holes.
    pub(in crate::geometry::overlay::exact_partition) fn polygon_groups(
        &self,
    ) -> Result<Vec<Vec<Vec<NodeId>>>> {
        let cells = &self.cells;
        let faces = (0..cells.face_count())
            .map(|face| (face != 0).then_some(face))
            .collect::<Vec<_>>();
        Ok(self
            .node_parts(selected_areal_layout(cells, &faces))?
            .polygons)
    }

    /// Select bounded faces by strict containment in other native face shells.
    pub(in crate::geometry::overlay::exact_partition) fn build_area_groups(
        &self,
    ) -> Result<Vec<Vec<Vec<NodeId>>>> {
        let cells = &self.cells;
        let labels = (0..cells.face_count())
            .map(|face| (face != 0).then_some(face))
            .collect::<Vec<_>>();
        let parts = self.coverage_parts(&labels, cells.face_count())?;
        let shells = parts
            .iter()
            .map(|part| {
                part.polygons
                    .iter()
                    .filter_map(|polygon| polygon.first())
                    .map(|ring| {
                        ring.iter()
                            .map(|node| cells.graph.node_image(node.0))
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let mut samples = Vec::with_capacity(shells.len());
        for (face, shells) in shells.iter().enumerate() {
            if let Some(node) = shells.iter().flatten().copied().min() {
                samples.push((cells.graph.site_xy(node), face, node));
            }
        }
        samples.sort_unstable_by(|a, b| a.0.x.total_cmp(&b.0.x));
        let mut depths = vec![0_usize; cells.face_count()];
        for (other, shells) in shells.iter().enumerate() {
            let Some([min_x, min_y, max_x, max_y]) = shells
                .iter()
                .flatten()
                .map(|&node| cells.graph.site_xy(node))
                .map(|point| [point.x, point.y, point.x, point.y])
                .reduce(|[a, b, c, d], [x, y, z, w]| [a.min(x), b.min(y), c.max(z), d.max(w)])
            else {
                continue;
            };
            let first = samples.partition_point(|(point, ..)| point.x < min_x);
            for &(point, face, _) in samples.iter().skip(first) {
                if point.x > max_x {
                    break;
                }
                if face == other || point.y < min_y || point.y > max_y {
                    continue;
                }
                if shells.iter().any(|shell| {
                    strictly_contains(shell.iter().map(|&node| cells.graph.site_xy(node)), point)
                }) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "shell samples record their face in the same native census as the depth column"
                    )]
                    let depth = &mut depths[face];
                    *depth = depth.wrapping_add(1);
                }
            }
        }
        let faces = shells
            .iter()
            .zip(depths)
            .enumerate()
            .map(|(face, (shells, depth))| {
                face != 0 && !shells.is_empty() && depth.is_multiple_of(2)
            })
            .collect::<Vec<_>>();
        Ok(self
            .node_parts(selected_areal_layout(cells, &faces))?
            .polygons)
    }

    /// Classify native spans, retaining each original edge's occurrence once.
    pub(in crate::geometry::overlay::exact_partition) fn polygonize_diagnostics(
        &self,
        source: &ExactSourceInventory,
        partition: &ExactPartition<'_>,
    ) -> PolygonizeDiagnostics {
        let cells = &self.cells;
        let dangles = dangling_spans(cells, None);
        let empty_rows = || vec![Vec::new(); source.operand_count()];
        let mut diagnostics = PolygonizeDiagnostics {
            cuts: empty_rows(),
            dangles: empty_rows(),
            invalid_rings: empty_rows(),
        };
        let source_row = |edge: u32| source.source_operand(edge as usize);
        let mut owners = Vec::new();
        let mut rows = Vec::new();
        for (span, (span_inputs, dangling)) in cells.span_input_rows().zip(dangles).enumerate() {
            owners.clear();
            rows.clear();
            for retained in span_inputs {
                owners.extend(
                    partition
                        .owners(retained.input)
                        .iter()
                        .map(|&(source, _)| source),
                );
            }
            owners.sort_unstable();
            owners.dedup();
            rows.extend(owners.iter().copied().map(source_row));
            rows.sort_unstable();
            rows.dedup();
            let dart = forward_dart(span);
            let same_face = cells.left_face(dart) == cells.left_face(dart ^ 1);
            let (target, closed) = if owners.len() > 1 {
                (&mut diagnostics.invalid_rings, true)
            } else if dangling {
                (&mut diagnostics.dangles, false)
            } else if same_face {
                (&mut diagnostics.cuts, false)
            } else {
                continue;
            };
            for &row in &rows {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "original operand IDs address the same row census in each diagnostic category"
                )]
                let reported = &mut target[row as usize];
                reported.push((span, closed));
            }
        }
        diagnostics
    }
}

/// Strict ray membership in a closed encoded shell; boundary points are outside.
fn strictly_contains(points: impl Iterator<Item = XY>, query: XY) -> bool {
    let mut points = points;
    let Some(mut previous) = points.next() else {
        return false;
    };
    let mut inside = false;
    for point in points {
        let sign =
            stored_orientation_sign(previous.x, previous.y, point.x, point.y, query.x, query.y);
        if sign == ExactSign::Zero
            && query.x >= previous.x.min(point.x)
            && query.x <= previous.x.max(point.x)
            && query.y >= previous.y.min(point.y)
            && query.y <= previous.y.max(point.y)
        {
            return false;
        }
        let below = previous.y <= query.y;
        if below != (point.y <= query.y)
            && (below && sign == ExactSign::Negative || !below && sign == ExactSign::Positive)
        {
            inside = !inside;
        }
        previous = point;
    }
    inside
}
