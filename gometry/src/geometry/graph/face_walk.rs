//! Reversible traversal of an admitted face dual.
//!
//! Each span is crossed once for inspection. Tree crossings enter a new face
//! and later emit their inverse; other crossings are temporary. Consumers keep
//! one source-winding vector rather than copying it into every face.

use crate::collections::csr::CsrRows;
use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;

/// A directed crossing between two faces through one span.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct FaceArc<F = u32> {
    pub(in crate::geometry) from: F,
    pub(in crate::geometry) to: F,
    pub(in crate::geometry) span: usize,
    pub(in crate::geometry) forward: bool,
}

/// Adjacency of one admitted global face directory and span namespace.
/// Pairing the arcs and row boundaries prevents cross-drawing offset access.
pub(in crate::geometry) struct FaceDual<F = u32> {
    arcs: CsrRows<FaceArc<F>>,
    spans: usize,
}

impl<F> FaceDual<F> {
    /// The number of admitted faces, including those with no arcs.
    pub(in crate::geometry) const fn face_count(&self) -> usize {
        self.arcs.row_count()
    }

    /// One admitted face's arcs in native construction order.
    pub(in crate::geometry) fn arcs_from(&self, face: usize) -> &[FaceArc<F>] {
        self.arcs.row(face)
    }

    /// Reverse each face's local crossing order, without changing its arcs or hosts.
    pub(in crate::geometry) fn reverse_each_face(&mut self) {
        self.arcs.reverse_each_row();
    }
}

impl<F: Copy + Into<u32>> FaceDual<F> {
    /// Group source-issued directed arcs in face order without changing their order
    /// within a face. Sparse providers may omit noncontributing spans or retain a
    /// single self crossing; `spans` is the complete original span domain.
    pub(in crate::geometry) fn try_from_directed(
        face_count: usize,
        spans: usize,
        arcs: &[FaceArc<F>],
    ) -> Result<Self> {
        face_count
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        for arc in arcs {
            if arc.to.into() as usize >= face_count || arc.span >= spans {
                return Err(GeometryErrorKind::Invalid(
                    "dual arc references an unknown face or span".into(),
                )
                .into());
            }
            if arc.from.into() as usize >= face_count {
                return Err(GeometryErrorKind::Invalid(
                    "dual arc references an unknown global face".into(),
                )
                .into());
            }
        }
        let Some(&fill) = arcs.first() else {
            return Ok(Self {
                arcs: CsrRows::empty(face_count),
                spans,
            });
        };
        let rows = CsrRows::group_admitted(
            face_count,
            arcs.iter().map(|&arc| (arc.from.into() as usize, arc)),
            fill,
        );
        Ok(Self { arcs: rows, spans })
    }

    /// Cross each contributing span once, starting at an admitted face of this dual.
    pub(in crate::geometry) fn walk(&self, seed: F) -> GlobalFaceWalk<'_, F> {
        GlobalFaceWalk::new(self, seed)
    }
}

impl FaceDual {
    /// Build the dual of an admitted paired native topology.
    pub(in crate::geometry) fn from_topology<C: super::CellTopology>(topology: &C) -> Self {
        Self::from_span_faces(topology.face_count(), topology.span_count(), |span| {
            topology.span_faces(span)
        })
    }

    /// Build a paired-span face dual in CSR order, retaining self crossings too.
    ///
    /// Counts and face IDs belong to one admitted arrangement. `forward` crosses
    /// from the first side to the second side supplied for that span. The source
    /// supplies immutable side rows; constructor passes may read them in either order.
    pub(in crate::geometry) fn from_span_faces<S: Fn(usize) -> [u32; 2]>(
        face_count: usize,
        span_count: usize,
        sides: S,
    ) -> Self {
        let fill = FaceArc {
            from: 0,
            to: 0,
            span: 0,
            forward: false,
        };
        let arcs = CsrRows::group_admitted_pairs(
            face_count,
            span_count,
            |span| {
                let [left, right] = sides(span);
                [
                    (left as usize, FaceArc {
                        from: left,
                        to: right,
                        span,
                        forward: true,
                    }),
                    (right as usize, FaceArc {
                        from: right,
                        to: left,
                        span,
                        forward: false,
                    }),
                ]
            },
            fill,
        );
        Self {
            arcs,
            spans: span_count,
        }
    }
}

struct FaceWalkFrame<'a, F> {
    pending: &'a [FaceArc<F>],
    undo: Option<(usize, i64)>,
}

/// A crossing to inspect, or the inverse of a completed subtree crossing.
pub(in crate::geometry) enum FaceWalkStep<F = u32> {
    /// The caller crosses this span, inspects both sides, then either enters
    /// `arc.to` or immediately restores the previous winding.
    Cross { arc: FaceArc<F>, enters_face: bool },
    /// Restore the parent face after visiting every descendant.
    Return { span: usize, multiplier: i64 },
}

/// Operation-local traversal over adjacency admitted by the dual builder.
pub(in crate::geometry) struct GlobalFaceWalk<'a, F = u32> {
    dual: &'a FaceDual<F>,
    seen_faces: Vec<bool>,
    seen_spans: Vec<bool>,
    stack: Vec<FaceWalkFrame<'a, F>>,
}

impl<'a, F: Copy + Into<u32>> GlobalFaceWalk<'a, F> {
    fn new(dual: &'a FaceDual<F>, seed: F) -> Self {
        let seed = seed.into() as usize;
        let mut seen_faces = vec![false; dual.face_count()];
        *seen_faces
            .get_mut(seed)
            .expect("the dual admitted its seed face") = true;
        Self {
            dual,
            seen_faces,
            seen_spans: vec![false; dual.spans],
            stack: vec![FaceWalkFrame {
                pending: dual.arcs_from(seed),
                undo: None,
            }],
        }
    }

    /// Number of faces in this walk's admitted CSR directory.
    pub(super) const fn face_count(&self) -> usize {
        self.seen_faces.len()
    }

    /// Whether the exhausted traversal reached every sewn global face.
    pub(in crate::geometry) fn is_complete(&self) -> bool {
        self.stack.is_empty() && self.seen_faces.iter().all(|&seen| seen)
    }
}

impl<F: Copy + Into<u32>> Iterator for GlobalFaceWalk<'_, F> {
    type Item = FaceWalkStep<F>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let frame = self.stack.last_mut()?;
            let Some((&arc, remaining)) = frame.pending.split_first() else {
                let frame = self.stack.pop().expect("the walk has a current frame");
                if let Some((span, multiplier)) = frame.undo {
                    return Some(FaceWalkStep::Return { span, multiplier });
                }
                continue;
            };
            frame.pending = remaining;
            let seen_span = self
                .seen_spans
                .get_mut(arc.span)
                .expect("dual arc spans belong to the quotient");
            if *seen_span {
                continue;
            }
            *seen_span = true;
            let seen_face = self
                .seen_faces
                .get_mut(arc.to.into() as usize)
                .expect("dual targets belong to the global faces");
            let enters_face = !*seen_face;
            if enters_face {
                *seen_face = true;
                self.stack.push(FaceWalkFrame {
                    pending: self.dual.arcs_from(arc.to.into() as usize),
                    undo: Some((arc.span, if arc.forward { -1 } else { 1 })),
                });
            }
            return Some(FaceWalkStep::Cross { arc, enters_face });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paired_dual_preserves_crossing_order_and_faces_without_arcs() {
        let mut dual = FaceDual::from_span_faces(3, 3, |span| match span {
            0 => [0, 1],
            1 => [0, 0],
            _ => [1, 0],
        });
        let expected = [(0, true), (1, true), (1, false), (2, false)];
        assert_eq!(dual.face_count(), 3);
        assert!(dual.arcs_from(2).is_empty());
        assert!(
            dual.arcs_from(0)
                .iter()
                .map(|arc| (arc.span, arc.forward))
                .eq(expected)
        );
        dual.reverse_each_face();
        assert!(
            dual.arcs_from(0)
                .iter()
                .map(|arc| (arc.span, arc.forward))
                .eq(expected.into_iter().rev())
        );
        assert!(dual.arcs_from(2).is_empty());
        let empty = FaceDual::<u32>::try_from_directed(3, 0, &[]).unwrap();
        assert_eq!(empty.face_count(), 3);
        assert!((0..3).all(|face| empty.arcs_from(face).is_empty()));
    }

    #[test]
    fn sparse_dual_preserves_shell_self_crossing_and_parent_rollback() {
        let mut dual = FaceDual::try_from_directed(2, 5, &[
            FaceArc {
                from: 1_u32,
                to: 0,
                span: 4,
                forward: false,
            },
            FaceArc {
                from: 0,
                to: 0,
                span: 3,
                forward: true,
            },
            FaceArc {
                from: 0,
                to: 1,
                span: 4,
                forward: true,
            },
        ])
        .unwrap();
        let [shell, connector] = dual.arcs_from(0) else {
            panic!("both face-zero arcs must remain")
        };
        assert_eq!((shell.span, connector.span), (3, 4));
        dual.reverse_each_face();
        let mut walk = dual.walk(0);
        assert!(matches!(
            walk.next(),
            Some(FaceWalkStep::Cross {
                arc: FaceArc { span: 4, .. },
                enters_face: true
            })
        ));
        assert!(matches!(
            walk.next(),
            Some(FaceWalkStep::Return {
                span: 4,
                multiplier: -1
            })
        ));
        assert!(matches!(
            walk.next(),
            Some(FaceWalkStep::Cross {
                arc: FaceArc { span: 3, .. },
                enters_face: false
            })
        ));
        assert!(walk.next().is_none());
        assert!(walk.is_complete());
    }
}
