//! Source-stable areal correspondence for known embedded graphs.
//!
//! Directed wall walks identify global faces independently of local numbering.
//! Query hosts and retained fans complete the comparison. Planar proofs may
//! retain a producer-established Exterior, closed surfaces may use a complete
//! wall anchor, and regional source footprints may use a directed face germ.

use super::{ResourceError, Result, Work};
use crate::geometry::GeometryErrorKind;
use crate::geometry::segments::ordering::try_sort_by_with_work;

/// Stable wall faces, vertex hosts and retained wall/line rotations.
///
/// Lines do not divide faces, but their ordered departures remain part of the
/// source correspondence. Indexed CSR and `GlobalFaces` are temporary
/// admission/candidate data.
pub(in crate::geometry) struct ArealSignature {
    pub(super) face_keys: Vec<Vec<u32>>,
    /// Distinguished exterior key; absent for closed-wall and source-germ roots.
    pub(super) exterior_face: Option<u32>,
    /// Stable query-vertex ID and its stable host; the scaffold component has none.
    pub(super) host_by_vertex: Vec<(u32, VertexHost)>,
    pub(super) fan_rows: Vec<(u32, Vec<u32>)>,
}

mod cells;
pub(in crate::geometry) use cells::{
    CellArealReference, CellArealSignature, FaceParent, FaceParents, ProofSpan,
};

/// A known vertex either belongs to the proof anchor or has an open host face.
/// A missing vertex is not an anchor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry) enum VertexHost {
    Anchor,
    OpenFace(u32),
}

impl VertexHost {
    /// The stable open-face key, absent for the anchor itself.
    pub(in crate::geometry) const fn face(self) -> Option<u32> {
        match self {
            Self::Anchor => None,
            Self::OpenFace(face) => Some(face),
        }
    }
}

impl ArealSignature {
    /// Stable distinguished-exterior key; absent for closed-wall and source-germ roots.
    pub(in crate::geometry) const fn exterior_face(&self) -> Option<u32> {
        self.exterior_face
    }

    /// Compare source-derived walls, directed face grouping, hosts and rotations.
    pub(in crate::geometry) fn matches(&self, candidate: &Self) -> bool {
        stable_areal_signatures_match(self, candidate)
    }

    /// Stable source vertices whose hosts or retained rotations disagree.
    ///
    /// These are refinement locations, not replacement reference sites. Missing
    /// source identities remain mismatches rather than becoming new vertices.
    pub(in crate::geometry) fn mismatched_vertices(&self, candidate: &Self) -> Vec<u32> {
        fn compare<T: Eq>(mut left: &[(u32, T)], mut right: &[(u32, T)], output: &mut Vec<u32>) {
            while let ([(x, reference), rest_left @ ..], [(y, candidate), rest_right @ ..]) =
                (left, right)
            {
                match x.cmp(y) {
                    std::cmp::Ordering::Less => {
                        output.push(*x);
                        left = rest_left;
                    },
                    std::cmp::Ordering::Greater => {
                        output.push(*y);
                        right = rest_right;
                    },
                    std::cmp::Ordering::Equal => {
                        if reference != candidate {
                            output.push(*x);
                        }
                        left = rest_left;
                        right = rest_right;
                    },
                }
            }
            output.extend(left.iter().chain(right).map(|row| row.0));
        }
        let mut result = Vec::new();
        compare(&self.host_by_vertex, &candidate.host_by_vertex, &mut result);
        compare(&self.fan_rows, &candidate.fan_rows, &mut result);
        result.sort_unstable();
        result.dedup();
        result
    }

    /// Host classification for a known stable vertex, including the anchor.
    pub(in crate::geometry) fn vertex_host(&self, vertex: u32) -> Option<VertexHost> {
        stable_vertex_value(&self.host_by_vertex, vertex).copied()
    }

    /// Whether a stable vertex's retained cyclic departures agree.
    pub(in crate::geometry) fn rotation_matches(&self, candidate: &Self, vertex: u32) -> bool {
        stable_vertex_value(&self.fan_rows, vertex)
            == stable_vertex_value(&candidate.fan_rows, vertex)
    }
}

/// Resolve a stable source key in one sorted signature column.
#[expect(
    clippy::indexing_slicing,
    reason = "the search issues an index into this same immutable column"
)]
fn stable_vertex_value<T>(rows: &[(u32, T)], vertex: u32) -> Option<&T> {
    let index = rows.binary_search_by_key(&vertex, |&(key, _)| key).ok()?;
    Some(&rows[index].1)
}

pub(super) fn stable_areal_signatures_match(
    reference: &ArealSignature,
    candidate: &ArealSignature,
) -> bool {
    reference.face_keys == candidate.face_keys
        && reference.exterior_face == candidate.exterior_face
        && reference.host_by_vertex == candidate.host_by_vertex
        && reference.fan_rows == candidate.fan_rows
}

/// Give directed boundary-cycle groups stable face ordinals independently of
/// the producer's local face numbering.
fn canonical_face_keys(
    mut face_keys: Vec<Vec<u32>>,
    work: &mut impl Work,
) -> Result<(Vec<Vec<u32>>, Vec<u32>)> {
    let face_count = face_keys.len();
    for key in &mut face_keys {
        try_sort_by_with_work(key, work, |left, right, work| {
            work.charge_into_error(1)?;
            Ok(left.cmp(right))
        })?;
    }
    work.charge_into_error(u64::try_from(face_count).map_err(|_| ResourceError::SizeOverflow)?)?;
    let mut face_order = (0..face_count).collect::<Vec<_>>();
    try_sort_by_with_work(&mut face_order, work, |left, right, work| {
        work.charge_into_error(1)?;
        let left = face_keys
            .get(*left)
            .ok_or_else(|| GeometryErrorKind::Invalid("stable left face key is unknown".into()))?;
        let right = face_keys
            .get(*right)
            .ok_or_else(|| GeometryErrorKind::Invalid("stable right face key is unknown".into()))?;
        Ok(left.cmp(right))
    })?;
    for pair in face_order.array_windows::<2>() {
        work.charge_into_error(1)?;
        let [left, right] = pair;
        let left_key = face_keys
            .get(*left)
            .ok_or_else(|| GeometryErrorKind::Invalid("stable left face key is unknown".into()))?;
        let right_key = face_keys
            .get(*right)
            .ok_or_else(|| GeometryErrorKind::Invalid("stable right face key is unknown".into()))?;
        if left_key == right_key {
            return Err(GeometryErrorKind::Invalid(
                "stable global faces do not have distinct boundary identities".into(),
            )
            .into());
        }
    }
    work.charge_into_error(u64::try_from(face_count).map_err(|_| ResourceError::SizeOverflow)?)?;
    let mut stable_face_id = vec![0_u32; face_count];
    let mut stable_keys = Vec::with_capacity(face_count);
    for (stable, face) in face_order.into_iter().enumerate() {
        work.charge_into_error(1)?;
        *stable_face_id
            .get_mut(face)
            .ok_or_else(|| GeometryErrorKind::Invalid("stable face ordinal is unknown".into()))? =
            u32::try_from(stable).map_err(|_| ResourceError::SizeOverflow)?;
        stable_keys.push(
            face_keys
                .get(face)
                .cloned()
                .ok_or_else(|| GeometryErrorKind::Invalid("stable face key is unknown".into()))?,
        );
    }
    Ok((stable_keys, stable_face_id))
}
