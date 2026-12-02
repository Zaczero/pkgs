//! Sparse ring windings along one reversible walk of a sewn face dual.
//!
//! Model owners supply directed source deltas and an admitted seed. One live
//! winding column records only changes in Euler-face order; unrelated faces
//! share preceding values instead of retaining a ring-by-face table.

use super::{FaceDual, FaceWalkStep};
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::Result;
use crate::work::Work;

/// Stage one signed ring-current row per canonical span, including empty spans.
/// Coordinate-model owners supply contributions in their own visit order; this
/// owner reduces cancelling occurrences before the face transport charges them.
pub(in crate::geometry) struct WindingDeltaBuilder(CsrBuilder<(usize, i64), usize>);

impl WindingDeltaBuilder {
    pub(in crate::geometry) fn new(span_count: usize) -> Self {
        Self(CsrBuilder::with_capacity(0, span_count))
    }

    /// Enroll the next canonical span's net changes in increasing ring order.
    /// The caller can clear and reuse the contribution slice's backing buffer.
    pub(in crate::geometry) fn push_span(
        &mut self,
        contributions: &mut [(usize, i64)],
    ) -> Result<()> {
        contributions.sort_unstable_by_key(|&(ring, _)| ring);
        self.0.push_row(
            contributions
                .chunk_by(|a, b| a.0 == b.0)
                .filter_map(|group| {
                    let (first, rest) = group.split_first()?;
                    let delta = rest
                        .iter()
                        .fold(first.1, |sum, &(_, delta)| sum.wrapping_add(delta));
                    (delta != 0).then_some((first.0, delta))
                }),
        )
    }

    /// Freeze one physical row per admitted canonical span.
    pub(in crate::geometry) fn finish(self) -> Result<WindingDeltas> {
        Ok(WindingDeltas(self.0.finish_rows()?))
    }
}

/// Nonzero ring deltas indexed by the spans of the issuing face dual.
pub(in crate::geometry) struct WindingDeltas(CsrRows<(usize, i64)>);

impl WindingDeltas {
    /// Walk the dual using its directional multiplier, charging before each
    /// admitted nonzero update. The seed ring namespace belongs to the caller.
    pub(in crate::geometry) fn transport<S: IntoIterator<Item = i64>, W: Work>(
        &self,
        seed: u32,
        dual: &FaceDual,
        initial: S,
        work: &mut W,
    ) -> Result<RingWindings> {
        RingWindings::transport(seed, dual, initial, |span, multiplier, state| {
            for &(ring, delta) in self.0.row(span) {
                work.charge_into_error(1)?;
                state.add(ring, delta.wrapping_mul(multiplier));
            }
            Ok(())
        })
    }
}

/// A ring's value until the next recorded Euler position.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct WindingChange {
    pub(in crate::geometry) position: usize,
    pub(in crate::geometry) value: i64,
}

/// Original-ring winding columns compressed over the canonical face namespace.
pub(in crate::geometry) struct RingWindings {
    faces: Vec<u32>,
    positions: Vec<usize>,
    rings: Vec<Vec<WindingChange>>,
}

/// Mutable construction state, released when transport finishes. Each
/// column's last change is authoritative even before that face is published.
pub(in crate::geometry) struct WindingState {
    result: RingWindings,
}

impl WindingState {
    /// Publish a first visit and the Euler position at which pending changes take effect.
    fn enter_face(&mut self, face: u32) {
        *self
            .result
            .positions
            .get_mut(face as usize)
            .expect("the walk visits a face of its admitted dual") = self.result.faces.len();
        self.result.faces.push(face);
    }

    /// Apply one directed occurrence to its admitted original ring.
    #[expect(
        clippy::indexing_slicing,
        reason = "source ring ordinals index the seed columns admitted for this transport"
    )]
    pub(in crate::geometry) fn add(&mut self, ring: usize, delta: i64) {
        let position = self.result.faces.len();
        let changes = &mut self.result.rings[ring];
        let (latest, earlier) = changes.split_last_mut().expect("each column has a seed");
        let value = latest.value.wrapping_add(delta);
        if latest.position == position {
            // The initial column entry is at position zero, before any
            // crossing. A pending change always has a predecessor.
            let previous = earlier.last().expect("a pending change follows the seed");
            if value == previous.value {
                changes.pop();
            } else {
                latest.value = value;
            }
        } else if value != latest.value {
            changes.push(WindingChange { position, value });
        }
    }
}

impl RingWindings {
    /// Native faces in the Euler visit order used by change positions.
    pub(in crate::geometry) const fn faces(&self) -> &[u32] {
        self.faces.as_slice()
    }

    /// Number of admitted winding columns, including constant columns.
    pub(in crate::geometry) const fn ring_count(&self) -> usize {
        self.rings.len()
    }

    /// Visit columns in admitted ring order without exposing their storage.
    pub(in crate::geometry) fn columns(&self) -> impl Iterator<Item = &[WindingChange]> {
        self.rings.iter().map(Vec::as_slice)
    }

    /// Winding at the first Euler face, in original ring order.
    pub(in crate::geometry) fn seed_values(&self) -> impl ExactSizeIterator<Item = i64> + '_ {
        self.rings
            .iter()
            .map(|changes| changes.first().expect("each winding has a seed").value)
    }

    /// The admitted ring's changes, starting with its seed at position zero.
    #[expect(
        clippy::indexing_slicing,
        reason = "ring ordinals index their admitted winding namespace"
    )]
    pub(in crate::geometry) fn changes(&self, ring: usize) -> &[WindingChange] {
        &self.rings[ring]
    }

    /// Whether the ring has a nonzero coefficient at any visited face.
    pub(in crate::geometry) fn has_nonzero(&self, ring: usize) -> bool {
        self.changes(ring).iter().any(|change| change.value != 0)
    }

    /// The ring's nonzero faces, in the same Euler order as its sparse column.
    #[expect(
        clippy::indexing_slicing,
        reason = "transport writes ordered face positions and removes the terminal return into no face"
    )]
    pub(in crate::geometry) fn nonzero_faces(&self, ring: usize) -> impl Iterator<Item = u32> + '_ {
        let changes = self.changes(ring);
        let end_positions = changes
            .iter()
            .skip(1)
            .map(|change| change.position)
            .chain(std::iter::once(self.faces.len()));
        changes
            .iter()
            .zip(end_positions)
            .filter(|(change, _)| change.value != 0)
            .flat_map(|(change, end)| self.faces[change.position..end].iter().copied())
    }

    /// Change the ring's winding gauge without modifying its ordered positions.
    #[expect(
        clippy::indexing_slicing,
        reason = "ring ordinals index their admitted winding namespace"
    )]
    pub(in crate::geometry) fn shift_gauge(&mut self, ring: usize, delta: i64) {
        if delta != 0 {
            for change in &mut self.rings[ring] {
                change.value = change.value.wrapping_add(delta);
            }
        }
    }

    /// Euler position of a face in this winding's admitted dual.
    pub(in crate::geometry) fn position(&self, face: u32) -> usize {
        *self
            .positions
            .get(face as usize)
            .expect("face belongs to the winding's dual")
    }

    /// Last change at or before the face, including the position-zero seed.
    pub(in crate::geometry) fn value(&self, ring: usize, face: u32) -> i64 {
        let position = self.position(face);
        let changes = self.changes(ring);
        let end = changes.partition_point(|change| change.position <= position);
        changes
            .get(end.wrapping_sub(1))
            .expect("each winding has a seed at position zero")
            .value
    }

    /// Changes after the seed, grouped in Euler-face order.
    pub(in crate::geometry) fn events(&self) -> Vec<(usize, usize, i64)> {
        let mut events = self
            .rings
            .iter()
            .enumerate()
            .flat_map(|(ring, changes)| {
                changes
                    .iter()
                    .skip(1)
                    .map(move |change| (change.position, ring, change.value))
            })
            .collect::<Vec<_>>();
        events.sort_unstable();
        events
    }

    /// Transport an admitted seed through one connected canonical face dual.
    ///
    /// The callback owns source interpretation and any work-budget error.
    /// The paired dual has two arcs per span, including self crossings.
    /// Reversible return crossings use the opposite multiplier. Ring counts
    /// cannot change during transport; a disconnected dual is an owner defect.
    #[expect(
        clippy::panic_in_result_fn,
        reason = "the sewn model supplies one connected global face dual, not one dual per chart"
    )]
    pub(in crate::geometry) fn transport<E, S: IntoIterator<Item = i64>>(
        seed: u32,
        dual: &FaceDual,
        initial: S,
        mut apply: impl FnMut(usize, i64, &mut WindingState) -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, E> {
        let mut walk = dual.walk(seed);
        let face_count = walk.face_count();
        let result = Self {
            faces: Vec::with_capacity(face_count),
            positions: vec![0; face_count],
            rings: initial
                .into_iter()
                .map(|value| vec![WindingChange { position: 0, value }])
                .collect(),
        };
        let mut state = WindingState { result };
        state.enter_face(seed);
        for step in walk.by_ref() {
            match step {
                FaceWalkStep::Cross { arc, enters_face } => {
                    if enters_face {
                        apply(arc.span, if arc.forward { 1 } else { -1 }, &mut state)?;
                        state.enter_face(arc.to);
                    }
                },
                FaceWalkStep::Return { span, multiplier } => apply(span, multiplier, &mut state)?,
            }
        }
        assert!(
            walk.is_complete(),
            "an admitted model's sewn face dual is connected"
        );
        for changes in &mut state.result.rings {
            if changes
                .last()
                .is_some_and(|change| change.position == face_count)
            {
                changes.pop();
            }
        }
        Ok(state.result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_deltas_keep_empty_spans_and_charge_only_noncancelling_changes() {
        let dual = FaceDual::from_span_faces(3, 2, |span| {
            let right = u32::try_from(span).unwrap();
            [right.wrapping_add(1), right]
        });
        let mut builder = WindingDeltaBuilder::new(2);
        builder
            .push_span(&mut [(1, 5), (0, 4), (1, -2), (0, -4)])
            .unwrap();
        builder.push_span(&mut []).unwrap();
        let deltas = builder.finish().unwrap();
        assert_eq!(deltas.0.row(0), [(1, 3)]);
        assert!(deltas.0.row(1).is_empty());

        let mut work = crate::geometry::RecordingWork::with_remaining("windings", 2).unwrap();
        let windings = deltas.transport(0, &dual, [7, 11], &mut work).unwrap();
        assert_eq!([0, 1, 2].map(|face| windings.value(0, face)), [7; 3]);
        assert_eq!([0, 1, 2].map(|face| windings.value(1, face)), [11, 8, 8]);
        assert_eq!(work.accepted, [1, 1]);
    }

    #[test]
    fn multiple_updates_on_a_face_retain_only_the_final_coefficient() {
        let dual = FaceDual::from_span_faces(3, 2, |span| {
            let right = u32::try_from(span).unwrap();
            [right.wrapping_add(1), right]
        });
        let windings = RingWindings::transport(0, &dual, [7, 11], |_, direction, state| {
            state.add(0, direction.wrapping_mul(3));
            state.add(0, direction.wrapping_mul(-3));
            state.add(1, direction.wrapping_mul(5));
            state.add(1, direction.wrapping_mul(-2));
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
        assert_eq!(windings.faces(), &[0, 1, 2]);
        assert_eq!(windings.changes(0).len(), 1);
        assert_eq!([0, 1, 2].map(|face| windings.value(0, face)), [7; 3]);
        assert_eq!([0, 1, 2].map(|face| windings.value(1, face)), [11, 8, 5]);
        assert_eq!(windings.events(), [(1, 1, 8), (2, 1, 5)]);
    }
}
