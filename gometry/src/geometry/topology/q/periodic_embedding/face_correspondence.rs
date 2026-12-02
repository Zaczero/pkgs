//! Face classes and the original-to-drawn correspondence on a periodic route.
//!
//! Ordinary routes compare native faces directly. Forced area routes compare
//! the classes left after forgetting non-areal cuts. Numeric IDs from opposite
//! drawings never establish a match.

use super::super::{GlobalFaceId, GlobalFaceTopology, QuotientFaces, Result, UnionFind};
use super::MandatoryPointStation;
use crate::work::Work;

/// A class ordinal issued by one drawing's face classification.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct FaceClass(u32);

/// Classify every native face, with an implicit identity in the ordinary case.
pub(super) struct StationFaceClasses {
    /// A complete native-to-area-class map, absent when each face is its own class.
    area: Option<Vec<FaceClass>>,
    count: usize,
}

impl StationFaceClasses {
    /// A line can subdivide a Q face without subdividing areal occupancy.
    /// When a certified parallel closes a gap, compare the original and routed
    /// hosts in the quotient that ignores only those line-only separators.
    pub(super) fn build(
        native: &QuotientFaces,
        faces: &GlobalFaceTopology,
        area_only: bool,
        work: &mut impl Work,
    ) -> Result<Self> {
        work.charge_product_into_error(faces.count, 3)?;
        if !area_only {
            return Ok(Self::identity(faces.count));
        }
        let mut joined = UnionFind::new(faces.count);
        for (span, sides) in native.spans.iter().zip(&faces.span_global_faces) {
            work.charge_into_error(1)?;
            work.charge_product_into_error(span.owners.len(), 1)?;
            if let Some([a, b]) = sides
                && span
                    .owners
                    .iter()
                    .all(|owner| owner.ring_transition.is_none())
            {
                joined.union_with_work(a.0 as usize, b.0 as usize, work)?;
            }
        }
        let mut roots = vec![None; faces.count];
        let mut rows = Vec::with_capacity(faces.count);
        let mut count = 0;
        for face in 0..faces.count {
            let root = joined.find_with_work(face, work)?;
            rows.push(intern_class(&mut roots, root, &mut count));
        }
        Ok(Self {
            area: Some(rows),
            count,
        })
    }

    const fn identity(count: usize) -> Self {
        Self { area: None, count }
    }

    pub(super) const fn count(&self) -> usize {
        self.count
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the area class table covers the issuing native face bank"
    )]
    fn class(&self, face: GlobalFaceId) -> FaceClass {
        self.area
            .as_ref()
            .map_or(FaceClass(face.0), |rows| rows[face.0 as usize])
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "union-find roots index the original face census"
)]
fn intern_class(roots: &mut [Option<FaceClass>], root: usize, count: &mut usize) -> FaceClass {
    *roots[root].get_or_insert_with(|| {
        let id = FaceClass(*count as u32);
        *count = count.wrapping_add(1);
        id
    })
}

/// One partial bijection between the original and drawn face classes.
/// A proved lost native face is allowed only in the original identity domain.
pub(super) struct FaceCorrespondence {
    original: StationFaceClasses,
    drawn: StationFaceClasses,
    lost: Option<GlobalFaceId>,
    forward: Vec<Option<FaceClass>>,
    reverse: Vec<Option<FaceClass>>,
}

impl FaceCorrespondence {
    pub(super) fn new(
        original: StationFaceClasses,
        drawn: StationFaceClasses,
        lost: Option<GlobalFaceId>,
    ) -> Self {
        debug_assert!(lost.is_none() || original.area.is_none());
        let forward = vec![None; original.count()];
        let reverse = vec![None; drawn.count()];
        Self {
            original,
            drawn,
            lost,
            forward,
            reverse,
        }
    }

    /// Install a witnessed pair. A conflicting pair leaves both maps untouched.
    #[expect(
        clippy::indexing_slicing,
        reason = "each table is sized by the issuing class census"
    )]
    pub(super) fn observe(&mut self, from: GlobalFaceId, to: GlobalFaceId) -> bool {
        if Some(from) == self.lost {
            return false;
        }
        let from = self.original.class(from);
        let to = self.drawn.class(to);
        let forward = &mut self.forward[from.0 as usize];
        let reverse = &mut self.reverse[to.0 as usize];
        if forward.is_some_and(|seen| seen != to) || reverse.is_some_and(|seen| seen != from) {
            return false;
        }
        *forward = Some(to);
        *reverse = Some(from);
        true
    }

    /// Both drawings are covered except for the explicitly lost original face.
    pub(super) fn is_complete(&self) -> bool {
        let lost = self.lost.map(|face| self.original.class(face));
        self.forward
            .iter()
            .enumerate()
            .all(|(i, image)| image.is_some() || lost == Some(FaceClass(i as u32)))
            && self.reverse.iter().all(Option::is_some)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the forward map accepts original class ordinals only"
    )]
    pub(super) fn image(&self, face: GlobalFaceId) -> Option<FaceClass> {
        self.forward[self.original.class(face).0 as usize]
    }

    pub(super) fn expects_any(&self, host: GlobalFaceId, sides: [GlobalFaceId; 2]) -> bool {
        self.image(host)
            .is_some_and(|host| self.touches_drawn_class(host, sides))
    }

    pub(super) fn touches_drawn_class(&self, host: FaceClass, sides: [GlobalFaceId; 2]) -> bool {
        sides.into_iter().any(|side| self.drawn.class(side) == host)
    }

    pub(super) fn agrees(&self, from: Option<GlobalFaceId>, to: Option<GlobalFaceId>) -> bool {
        from.and_then(|face| self.image(face)) == to.map(|face| self.drawn.class(face))
    }

    /// Read back the native drawn host when classes are not coalesced.
    pub(super) fn native_image(&self, from: GlobalFaceId) -> Option<GlobalFaceId> {
        debug_assert!(self.drawn.area.is_none());
        self.image(from).map(|class| GlobalFaceId(class.0))
    }
}

/// Name the one open sewn face whose entire boundary is confined.
/// A surviving span (even a wire), pole germ, or independently hosted
/// component/root would require a surviving face. The producer has proved
/// one connected unicyclic cluster of confined original spans; the sole
/// separating face enclosed by those spans is its bounded interior.
pub(super) fn confined_sewn_face(
    native: &QuotientFaces,
    mandatory: &[Option<MandatoryPointStation>],
    faces: &GlobalFaceTopology,
    removed: &[bool],
    work: &mut impl Work,
) -> Result<Option<GlobalFaceId>> {
    work.charge_product_into_error(faces.count, 2)?;
    let mut evidence = vec![ConfinedFaceEvidence::default(); faces.count];
    for (&removed, &sides) in removed.iter().zip(&faces.span_global_faces) {
        work.charge_into_error(1)?;
        if let Some([a, b]) = sides {
            if !removed {
                for face in [a, b] {
                    confined_evidence(&mut evidence, face).required = true;
                }
            } else if a != b {
                for face in [a, b] {
                    confined_evidence(&mut evidence, face).separating = true;
                }
            }
        } else if removed {
            return Ok(None);
        }
    }
    work.charge_product_into_error(faces.source_node_faces.len(), 1)?;
    let mut transfer = vec![false; faces.source_node_faces.len()];
    for (ordinal, station) in mandatory.iter().enumerate() {
        work.charge_into_error(1)?;
        if matches!(station, Some(MandatoryPointStation::ConfinedFace(_))) {
            mark_transferred(&mut transfer, native.source_point_bank(ordinal).node);
        }
    }
    for (face, transfer) in faces.source_node_faces.iter().zip(transfer) {
        work.charge_into_error(1)?;
        if !transfer && let Some(face) = face {
            confined_evidence(&mut evidence, *face).required = true;
        }
    }
    for face in &faces.component_hosts {
        work.charge_into_error(1)?;
        if let Some(face) = face {
            confined_evidence(&mut evidence, *face).required = true;
        }
    }
    for face in [
        faces.cut_interval_faces.first(),
        faces.cut_interval_faces.last(),
    ]
    .into_iter()
    .flatten()
    {
        work.charge_into_error(1)?;
        confined_evidence(&mut evidence, *face).required = true;
    }
    let mut lost = None;
    for (
        i,
        ConfinedFaceEvidence {
            separating,
            required,
        },
    ) in evidence.into_iter().enumerate()
    {
        work.charge_into_error(1)?;
        if separating && !required && lost.replace(GlobalFaceId(i as u32)).is_some() {
            return Ok(None);
        }
    }
    Ok(lost)
}

/// Mark the physical node whose original hosted point is transferred.
#[expect(
    clippy::indexing_slicing,
    reason = "the transfer census covers all physical nodes in the issued quotient"
)]
const fn mark_transferred(transferred: &mut [bool], node: super::super::QNodeId) {
    transferred[node.0 as usize] = true;
}

/// Source evidence for whether a single open face may disappear.
#[derive(Clone, Copy, Default)]
struct ConfinedFaceEvidence {
    /// This face borders a removed span that once separated two faces.
    separating: bool,
    /// A surviving incidence or independently hosted object still names this face.
    required: bool,
}

#[expect(
    clippy::indexing_slicing,
    reason = "evidence covers every face in the issued topology"
)]
const fn confined_evidence(
    evidence: &mut [ConfinedFaceEvidence],
    face: GlobalFaceId,
) -> &mut ConfinedFaceEvidence {
    &mut evidence[face.0 as usize]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn face_pairing_requires_both_censuses_except_for_the_proved_loss() {
        let [a, b, lost] = [GlobalFaceId(0), GlobalFaceId(1), GlobalFaceId(2)];
        let mut map = FaceCorrespondence::new(
            StationFaceClasses::identity(3),
            StationFaceClasses::identity(2),
            Some(lost),
        );
        assert!(!map.is_complete());
        assert!(map.observe(a, b));
        assert!(!map.observe(a, a));
        assert!(!map.observe(b, b));
        assert!(!map.observe(lost, a));
        assert!(!map.is_complete());
        assert!(map.observe(b, a));
        assert!(map.is_complete());
        assert_eq!(map.native_image(a), Some(b));
        assert!(map.agrees(Some(b), Some(a)));
        assert!(!map.agrees(Some(a), Some(a)));
        assert!(map.agrees(Some(lost), None));
    }

    #[test]
    fn an_area_face_pair_covers_all_faces_in_its_class() {
        let [a, b, c] = [GlobalFaceId(0), GlobalFaceId(1), GlobalFaceId(2)];
        let mut map = FaceCorrespondence::new(
            StationFaceClasses {
                area: Some(vec![FaceClass(0), FaceClass(0), FaceClass(1)]),
                count: 2,
            },
            StationFaceClasses::identity(2),
            None,
        );
        assert!(map.observe(a, b));
        assert!(map.observe(c, a));
        assert!(map.is_complete());
        assert!(map.agrees(Some(b), Some(b)));
        assert!(map.expects_any(b, [a, b]));
        assert!(!map.expects_any(b, [a, a]));
    }
}
