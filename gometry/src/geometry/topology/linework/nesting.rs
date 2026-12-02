//! Shell/hole nesting over the native linework owner's coarsened faces.
//!
//! The caller lends directed curve identities and their opposite faces. These
//! roles select existing faces; they do not construct another graph or perform
//! point-membership searches.

use std::collections::VecDeque;

use crate::error::{ResourceError, Result};
use crate::geographic::ChartPole;
use crate::geometry::GeometryErrorKind;
use crate::geometry::segments::ordering::try_sort_with_work;
use crate::geometry::topology::q::{GlobalFaceId, QDartId};
use crate::work::Work;

/// One boundary cycle in its borrowing owner's stable face/dart namespace.
#[derive(Clone, Debug)]
pub(in crate::geometry::topology) struct FaceBoundaryCycle {
    pub(in crate::geometry::topology) face: GlobalFaceId,
    pub(in crate::geometry::topology) darts: Vec<QDartId>,
}

/// Retained chart interpretation of one native boundary cycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry::topology) enum FaceCycleRole {
    /// A shell or hole, optionally naming its enclosed geographic pole.
    Classified {
        is_hole: bool,
        named_pole: Option<ChartPole>,
    },
    /// The cycle does not bound a selected chart-side region.
    Unbounded,
}

/// Identify the exterior from already classified native boundary cycles.
pub(in crate::geometry::topology) fn unbounded_face_from_cycle_roles(
    cycles: &[FaceBoundaryCycle],
    cycle_roles: &[FaceCycleRole],
    face_count: usize,
    work: &mut impl Work,
) -> Result<Option<GlobalFaceId>> {
    if cycles.len() != cycle_roles.len() {
        return Err(GeometryErrorKind::Invalid(
            "Q face cycles do not match their exact ring roles".into(),
        )
        .into());
    }
    work.charge_into_error(u64::try_from(face_count).map_err(|_| ResourceError::SizeOverflow)?)?;
    let mut role_facts = vec![0_u8; face_count];
    for (cycle, &role) in cycles.iter().zip(cycle_roles) {
        work.charge_into_error(1)?;
        let facts = role_facts.get_mut(cycle.face.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q linework cycle has an unknown face".into())
        })?;
        match role {
            FaceCycleRole::Classified { is_hole: false, .. } => *facts |= 1,
            FaceCycleRole::Classified {
                is_hole: true,
                named_pole: None,
            } => *facts |= 2,
            FaceCycleRole::Classified {
                is_hole: true,
                named_pole: Some(_),
            } => {},
            FaceCycleRole::Unbounded => *facts |= 4,
        }
    }
    let mut exterior = None;
    for (face, facts) in role_facts.into_iter().enumerate() {
        work.charge_into_error(1)?;
        if facts & 4 == 0 && (facts & 1 != 0 || facts & 2 == 0) {
            continue;
        }
        let candidate = GlobalFaceId(u32::try_from(face).map_err(|_| ResourceError::SizeOverflow)?);
        if exterior.is_some_and(|previous| previous != candidate) {
            return Err(GeometryErrorKind::Invalid(
                "Q linework roles identify multiple exterior faces".into(),
            )
            .into());
        }
        exterior = Some(candidate);
    }
    Ok(exterior)
}

/// Alternate fill depth at holes without toggling across adjacent shell faces.
///
/// `opposite_face` lends the actual coarsened face on the supplied paired dart.
/// Face and curve IDs belong to that one native owner.
pub(in crate::geometry::topology) fn face_nesting_selection(
    face_count: usize,
    cycles: &[FaceBoundaryCycle],
    cycle_roles: &[FaceCycleRole],
    exterior: GlobalFaceId,
    opposite_face: impl Fn(QDartId) -> Result<GlobalFaceId>,
    work: &mut impl Work,
) -> Result<Vec<bool>> {
    if cycles.len() != cycle_roles.len() {
        return Err(GeometryErrorKind::Invalid(
            "Q face cycles do not match their exact ring roles".into(),
        )
        .into());
    }
    work.charge_into_error(
        u64::try_from(
            face_count
                .checked_add(cycles.len())
                .ok_or(ResourceError::SizeOverflow)?,
        )
        .map_err(|_| ResourceError::SizeOverflow)?,
    )?;
    let mut children = Vec::with_capacity(face_count);
    children.resize_with(face_count, Vec::<GlobalFaceId>::new);
    let mut parent = vec![None; face_count];
    for (cycle, &role) in cycles.iter().zip(cycle_roles) {
        work.charge_into_error(1)?;
        let FaceCycleRole::Classified {
            is_hole,
            named_pole,
        } = role
        else {
            continue;
        };
        if named_pole.is_some() || !is_hole {
            continue;
        }
        // The exterior's reverse cycles bound its complement, not children
        // nested inside a selected face.
        if cycle.face == exterior {
            continue;
        }
        let mut child_faces = Vec::with_capacity(cycle.darts.len());
        for &dart in &cycle.darts {
            work.charge_into_error(1)?;
            let opposite = opposite_face(QDartId(dart.0 ^ 1))?;
            if opposite == cycle.face {
                continue;
            }
            if opposite == exterior {
                return Err(GeometryErrorKind::Invalid(
                    "a geographic linework hole reaches the Q exterior face".into(),
                )
                .into());
            }
            child_faces.push(opposite);
        }
        if child_faces.is_empty() {
            return Err(GeometryErrorKind::Invalid(
                "a geographic linework hole has no child face".into(),
            )
            .into());
        }
        try_sort_with_work(&mut child_faces, work)?;
        work.charge_into_error(
            u64::try_from(child_faces.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        child_faces.dedup();
        for child in child_faces {
            work.charge_into_error(1)?;
            let parent_slot = parent.get_mut(child.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("a geographic linework child face is unknown".into())
            })?;
            if parent_slot.is_some_and(|previous| previous != cycle.face) {
                return Err(GeometryErrorKind::Invalid(
                    "a geographic linework face has multiple enclosing holes".into(),
                )
                .into());
            }
            if parent_slot.is_none() {
                *parent_slot = Some(cycle.face);
                children
                    .get_mut(cycle.face.0 as usize)
                    .ok_or_else(|| {
                        GeometryErrorKind::Invalid(
                            "a geographic linework parent face is unknown".into(),
                        )
                    })?
                    .push(child);
            }
        }
    }

    let mut depths = vec![None; face_count];
    *depths
        .get_mut(exterior.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q has no exterior face".into()))? = Some(-1_i64);
    let mut pending = VecDeque::new();
    for face in 0..face_count {
        work.charge_into_error(1)?;
        if face != exterior.0 as usize && parent.get(face).copied().flatten().is_none() {
            *depths.get_mut(face).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q linework root face is unknown".into())
            })? = Some(0);
            pending.push_back(GlobalFaceId(
                u32::try_from(face).map_err(|_| ResourceError::SizeOverflow)?,
            ));
        }
    }
    while let Some(host) = pending.pop_front() {
        work.charge_into_error(1)?;
        let host_depth = depths
            .get(host.0 as usize)
            .copied()
            .flatten()
            .ok_or_else(|| GeometryErrorKind::Invalid("Q face nesting depth is missing".into()))?;
        let child_depth = host_depth
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        let hosted = children.get(host.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q linework parent face is unknown".into())
        })?;
        for &child in hosted {
            work.charge_into_error(1)?;
            let depth = depths.get_mut(child.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q linework child face is unknown".into())
            })?;
            match *depth {
                Some(previous) if previous != child_depth => {
                    return Err(GeometryErrorKind::Invalid(
                        "Q hole cycles give a face conflicting nesting depths".into(),
                    )
                    .into());
                },
                Some(_) => {},
                None => {
                    *depth = Some(child_depth);
                    pending.push_back(child);
                },
            }
        }
    }

    let mut selected = Vec::with_capacity(face_count);
    for depth in depths {
        work.charge_into_error(1)?;
        let depth = depth.ok_or_else(|| {
            GeometryErrorKind::Invalid("Q hole cycles do not reach every global face".into())
        })?;
        selected.push(depth.rem_euclid(2) == 0);
    }
    Ok(selected)
}
