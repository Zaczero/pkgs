//! Selected-side composition for source-labelled derived native drawings.
//!
//! Construction supplies incidence and original row transitions. A complete
//! source-established face seed carries background/Full occupancy. Persistent
//! row sets transport that state without a dense face-by-row table; conflicts
//! return to the source-bound refinement owner before any coverage publication.

use super::super::FaceDual;
use super::{RowSet, RowSetBuilder, RowSupport};
use crate::collections::csr::CsrBuilder;
use crate::error::Result;
use crate::geometry::graph::CellTopology;

/// One original row's selected interior on a directed proxy's two sides.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct BoundaryTransition {
    /// Admitted row in the enclosing original logical-row directory.
    pub(in crate::geometry) row: usize,
    /// Occupancy on canonical forward-span left and right, respectively.
    pub(in crate::geometry) inside: [bool; 2],
}

/// Complete occupancy of one native face, established by source correspondence.
pub(in crate::geometry) struct BoundarySeed {
    /// Face in the current derived drawing, not in an original group's namespace.
    pub(in crate::geometry) face: u32,
    /// Original logical rows selecting this face; all omitted rows are outside.
    pub(in crate::geometry) rows: Vec<usize>,
}

/// A source relationship that cannot yet be composed on the supplied drawing.
///
/// This is refinement feedback, not an unsupported-map or invalid-input error.
pub(in crate::geometry) enum BoundaryConflict {
    /// Coincident uses or a face crossing disagree on a represented row's side.
    Transition {
        /// Derived span whose original interval uses localize the discrepancy.
        span: usize,
    },
    /// Independently source-established seeds disagree at this derived face.
    Seed {
        /// Face requiring source-host/branch admission feedback.
        face: u32,
    },
    /// The supplied seeds do not reach this native dual component.
    Unseeded {
        /// Face requiring a complete source-established occupancy seed.
        face: u32,
    },
}

/// Completed represented support, or a localized source-composition conflict.
pub(in crate::geometry) enum BoundarySupportAttempt {
    /// All faces and transitions agree; ordinary row overlap is still observable.
    Admitted(RowSupport),
    /// The caller must refine or jointly reconstruct before classifying coverage.
    Conflict(BoundaryConflict),
}

/// Occupancy labels and pending work share the same derived-face namespace.
struct BoundaryOccupancy {
    roots: Vec<Option<RowSet>>,
    pending: Vec<u32>,
}

impl BoundaryOccupancy {
    fn new(face_count: usize) -> Self {
        Self {
            roots: vec![None; face_count],
            pending: Vec::with_capacity(face_count),
        }
    }

    /// Establish a face state once, or report disagreement with its existing state.
    #[expect(
        clippy::indexing_slicing,
        reason = "only validated seeds and arcs of this same derived topology reach the occupancy bank"
    )]
    fn assign(&mut self, face: u32, root: RowSet) -> Result<(), BoundaryConflict> {
        let slot = &mut self.roots[face as usize];
        if let Some(old) = *slot {
            if old != root {
                return Err(BoundaryConflict::Seed { face });
            }
        } else {
            *slot = Some(root);
            self.pending.push(face);
        }
        Ok(())
    }

    /// Pop the most recently admitted state, preserving the dual traversal order.
    #[expect(
        clippy::indexing_slicing,
        reason = "assignment records the label before pushing its face"
    )]
    fn next(&mut self) -> Option<(u32, RowSet)> {
        self.pending.pop().map(|face| {
            (
                face,
                self.roots[face as usize].expect("queued faces have complete occupancy"),
            )
        })
    }

    /// Return complete occupancy, identifying the first face not reached.
    fn finish(self) -> Result<Vec<RowSet>, BoundaryConflict> {
        let mut occupied = Vec::with_capacity(self.roots.len());
        for (face, root) in self.roots.into_iter().enumerate() {
            let Some(root) = root else {
                return Err(BoundaryConflict::Unseeded { face: face as u32 });
            };
            occupied.push(root);
        }
        Ok(occupied)
    }
}

impl RowSupport {
    /// Compose polygonal original-row support on an already constructed drawing.
    ///
    /// `uses(span, scratch)` appends source uses in canonical forward direction.
    /// Opposite uses of the same row cancel when an encoded microscopic face
    /// disappears. Repeated noncancelled transitions remain a conflict rather
    /// than selecting an arbitrary area owner. `seeds` are complete row states,
    /// including source Full/exterior occupancy; no ring area chooses a side.
    #[expect(
        clippy::panic_in_result_fn,
        reason = "transition and seed rows come from the source row directory; seed faces come from this drawing, while geometric disagreements remain explicit conflicts"
    )]
    pub(in crate::geometry) fn from_boundaries(
        topology: &impl CellTopology,
        row_count: usize,
        mut uses: impl FnMut(usize, &mut Vec<BoundaryTransition>),
        seeds: &[BoundarySeed],
    ) -> Result<BoundarySupportAttempt> {
        let mut changes =
            CsrBuilder::<(usize, bool), usize>::with_capacity(0, topology.span_count());
        let mut sides = Vec::new();
        let mut transitions = Vec::new();
        for span in 0..topology.span_count() {
            sides.clear();
            uses(span, &mut sides);
            sides.sort_unstable_by_key(|entry| entry.row);
            transitions.reserve(sides.len());
            for group in sides.chunk_by(|a, b| a.row == b.row) {
                let row = group
                    .first()
                    .expect("a group of source uses is nonempty")
                    .row;
                assert!(
                    row < row_count,
                    "boundary rows belong to the original directory"
                );
                let coefficient = group.iter().fold(0_i64, |sum, entry| {
                    sum.wrapping_add(
                        i64::from(entry.inside[0]).wrapping_sub(i64::from(entry.inside[1])),
                    )
                });
                match coefficient {
                    0 => {},
                    -1 | 1 => transitions.push((row, coefficient == 1)),
                    _ => {
                        return Ok(BoundarySupportAttempt::Conflict(
                            BoundaryConflict::Transition { span },
                        ));
                    },
                }
            }
            changes.append_row(&mut transitions)?;
        }
        let changes = changes.finish_rows()?;
        let mut sets = RowSetBuilder::new(row_count)?;
        let mut occupancy = BoundaryOccupancy::new(topology.face_count());
        for seed in seeds {
            assert!(
                (seed.face as usize) < occupancy.roots.len(),
                "boundary seeds belong to the derived drawing"
            );
            let mut root = RowSet::EMPTY;
            for &row in &seed.rows {
                assert!(
                    row < row_count,
                    "seed rows belong to the original directory"
                );
                root = sets.set(root, row, true);
            }
            if let Err(conflict) = occupancy.assign(seed.face, root) {
                return Ok(BoundarySupportAttempt::Conflict(conflict));
            }
        }
        let dual = FaceDual::from_topology(topology);
        while let Some((face, current)) = occupancy.next() {
            for arc in dual.arcs_from(face as usize) {
                let mut next = current;
                for &(row, left_inside) in changes.row(arc.span) {
                    let before = left_inside == arc.forward;
                    if sets.contains(current, row) != before {
                        return Ok(BoundarySupportAttempt::Conflict(
                            BoundaryConflict::Transition { span: arc.span },
                        ));
                    }
                    next = sets.set(next, row, !before);
                }
                if let Err(conflict) = occupancy.assign(arc.to, next) {
                    return Ok(BoundarySupportAttempt::Conflict(conflict));
                }
            }
        }
        let occupied = match occupancy.finish() {
            Ok(occupied) => occupied,
            Err(conflict) => return Ok(BoundarySupportAttempt::Conflict(conflict)),
        };
        Ok(BoundarySupportAttempt::Admitted(Self::from_parts(
            topology,
            sets,
            occupied,
            vec![RowSet::EMPTY; topology.span_count()],
            vec![RowSet::EMPTY; topology.span_count()],
            vec![RowSet::EMPTY; topology.node_count()],
            std::iter::empty(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::overlay::DerivedPlanarDrawing;
    use crate::geometry::{Segment, XY};

    fn drawing(rings: &[[[f64; 2]; 5]]) -> DerivedPlanarDrawing<usize> {
        let inputs = rings
            .iter()
            .enumerate()
            .flat_map(|(row, ring)| {
                ring.array_windows::<2>().map(move |&[a, b]| {
                    (
                        Segment {
                            start: XY::new(a[0], a[1]),
                            end: XY::new(b[0], b[1]),
                        },
                        row,
                    )
                })
            })
            .collect();
        DerivedPlanarDrawing::build(inputs, "coverage").unwrap()
    }

    fn support(drawing: &DerivedPlanarDrawing<usize>, rows: usize) -> RowSupport {
        let attempt = RowSupport::from_boundaries(
            drawing.cells(),
            rows,
            |span, scratch| {
                scratch.extend(
                    drawing
                        .span_uses(span)
                        .iter()
                        .map(|use_| BoundaryTransition {
                            row: *drawing.binding(use_.input),
                            inside: if use_.reversed {
                                [false, true]
                            } else {
                                [true, false]
                            },
                        }),
                );
            },
            &[BoundarySeed {
                face: 0,
                rows: Vec::new(),
            }],
        )
        .unwrap();
        let BoundarySupportAttempt::Admitted(support) = attempt else {
            panic!("ordinary closed input boundaries must compose without source refinement")
        };
        support
    }

    #[test]
    fn adjacent_rows_keep_one_shared_interface_and_independent_interiors() {
        let drawing = drawing(&[
            [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]],
            [[1.0, 0.0], [2.0, 0.0], [2.0, 1.0], [1.0, 1.0], [1.0, 0.0]],
        ]);
        let support = support(&drawing, 2);
        assert!(
            support
                .faces
                .iter()
                .all(|&face| support.sets.count(face) <= 1)
        );
        assert_eq!(
            support
                .spans
                .iter()
                .filter(|span| support.sets.count(span.boundary) == 2)
                .count(),
            1
        );
        for row in 0..2 {
            assert!(
                support
                    .faces
                    .iter()
                    .any(|&face| support.sets.contains(face, row))
            );
            assert_eq!(support.boundary_spans(row).len(), 4);
        }
    }

    #[test]
    fn resolvable_overlap_survives_an_unrelated_distant_component() {
        let drawing = drawing(&[
            [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]],
            [[0.5, 0.0], [1.5, 0.0], [1.5, 1.0], [0.5, 1.0], [0.5, 0.0]],
            [
                [1e15, 1e15],
                [1e15 + 1.0, 1e15],
                [1e15 + 1.0, 1e15 + 1.0],
                [1e15, 1e15 + 1.0],
                [1e15, 1e15],
            ],
        ]);
        let support = support(&drawing, 3);
        assert!(
            support
                .faces
                .iter()
                .any(|&face| { support.sets.contains(face, 0) && support.sets.contains(face, 1) })
        );
        assert!(
            support
                .faces
                .iter()
                .any(|&face| { support.sets.contains(face, 2) && support.sets.count(face) == 1 })
        );
    }

    #[test]
    fn local_narrow_overlap_is_not_erased_at_a_distant_components_ulp() {
        // The local strip has exact width 2^-27, much smaller than the distant
        // component's 0.125 coordinate ULP. Its unit-height area is still an
        // ordinary representable source feature, not construction noise.
        let width = 1.0 / 134_217_728.0;
        let left = 1.0 - width;
        let drawing = drawing(&[
            [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]],
            [[left, 0.0], [2.0, 0.0], [2.0, 1.0], [left, 1.0], [
                left, 0.0,
            ]],
            [
                [1e15, 1e15],
                [1e15 + 1.0, 1e15],
                [1e15 + 1.0, 1e15 + 1.0],
                [1e15, 1e15 + 1.0],
                [1e15, 1e15],
            ],
        ]);
        let support = support(&drawing, 3);
        let face = support
            .faces
            .iter()
            .position(|&face| support.sets.contains(face, 0) && support.sets.contains(face, 1))
            .expect("the exact rectangle-intersection strip remains occupied by both rows")
            as u32;
        let cells = drawing.cells();
        let mut double_area = 0.0;
        for span in 0..cells.span_count() {
            let [left_face, right_face] = cells.span_faces(span);
            if (left_face == face) == (right_face == face) {
                continue;
            }
            let mut nodes = cells.span_nodes(span);
            if right_face == face {
                nodes.reverse();
            }
            let [a, b] = nodes.map(|node| drawing.point(node));
            double_area += a.x * b.y - b.x * a.y;
        }
        // On these axis-aligned dyadic coordinates the shoelace terms and their
        // subtraction are exact. The independent oracle is width * unit height.
        assert_eq!(double_area * 0.5, width);
    }
}
