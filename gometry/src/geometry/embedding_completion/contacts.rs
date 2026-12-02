#[cfg(test)]
use std::cell::Cell;
use std::collections::BTreeSet;
use std::ops::ControlFlow;

use super::{ResourceError, Result, Work};
use crate::geometry::exact_point::exact_orientation_with_work;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segment_index::sweep::for_each_overlapping_bounds_pair_with_work;
use crate::geometry::topology::{
    ExactChartPoint, exact_segments_intersect_with_work, point_on_exact_segment_with_work,
};
use crate::geometry::{
    Bounds, GeometryErrorKind, for_each_overlapping_bounds_cross_pair_with_work,
};

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct ContactCheckProgress {
    pub(super) bounds_attempted: usize,
    pub(super) bounds_completed: usize,
    pub(super) identity_attempted: usize,
    pub(super) identity_completed: usize,
}

#[cfg(test)]
thread_local! {
    static CONTACT_CHECK_PROGRESS: Cell<ContactCheckProgress> =
        const { Cell::new(ContactCheckProgress {
            bounds_attempted: 0,
            bounds_completed: 0,
            identity_attempted: 0,
            identity_completed: 0,
        }) };
}

#[cfg(test)]
pub(super) fn reset_contact_check_progress() {
    CONTACT_CHECK_PROGRESS.with(|progress| progress.set(ContactCheckProgress::default()));
}

#[cfg(test)]
pub(super) fn contact_check_progress() -> ContactCheckProgress {
    CONTACT_CHECK_PROGRESS.with(Cell::get)
}

#[cfg(test)]
fn record_bounds_attempt() {
    CONTACT_CHECK_PROGRESS.with(|progress| {
        let mut value = progress.get();
        value.bounds_attempted = value.bounds_attempted.wrapping_add(1);
        progress.set(value);
    });
}

#[cfg(test)]
fn record_bounds_complete() {
    CONTACT_CHECK_PROGRESS.with(|progress| {
        let mut value = progress.get();
        value.bounds_completed = value.bounds_completed.wrapping_add(1);
        progress.set(value);
    });
}

#[cfg(test)]
fn record_identity_attempt() {
    CONTACT_CHECK_PROGRESS.with(|progress| {
        let mut value = progress.get();
        value.identity_attempted = value.identity_attempted.wrapping_add(1);
        progress.set(value);
    });
}

#[cfg(test)]
fn record_identity_complete() {
    CONTACT_CHECK_PROGRESS.with(|progress| {
        let mut value = progress.get();
        value.identity_completed = value.identity_completed.wrapping_add(1);
        progress.set(value);
    });
}

pub(super) fn outward_bounds(point: &ExactChartPoint, work: &mut impl Work) -> Result<Bounds> {
    #[cfg(test)]
    record_bounds_attempt();
    let [min_x, min_y, max_x, max_y] = point.outward_bounds_with_work(work)?;
    #[cfg(test)]
    record_bounds_complete();
    Ok(Bounds::new_raw(min_x, min_y, max_x, max_y))
}

fn outward_segment_bounds(
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<Bounds> {
    #[cfg(test)]
    record_bounds_attempt();
    let [start_min_x, start_min_y, start_max_x, start_max_y] =
        start.outward_bounds_with_work(work)?;
    let [end_min_x, end_min_y, end_max_x, end_max_y] = end.outward_bounds_with_work(work)?;
    #[cfg(test)]
    record_bounds_complete();
    Ok(Bounds::new_raw(
        start_min_x.min(end_min_x),
        start_min_y.min(end_min_y),
        start_max_x.max(end_max_x),
        start_max_y.max(end_max_y),
    ))
}

/// Exact contacts of the supplied isolated coordinate ports with known edges.
pub(super) fn point_edge_contacts(
    points: &[ExactChartPoint],
    isolated_vertices: &[u32],
    edge_nodes: &[[u32; 2]],
    work: &mut impl Work,
) -> Result<BTreeSet<(u32, usize)>> {
    work.charge_into_error(
        u64::try_from(isolated_vertices.len()).map_err(|_| ResourceError::SizeOverflow)?,
    )?;
    let mut point_bounds = Vec::with_capacity(isolated_vertices.len());
    for &vertex in isolated_vertices {
        work.charge_into_error(1)?;
        let point = points
            .get(vertex as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("isolated graph point is unknown".into()))?;
        point_bounds.push(outward_bounds(point, work)?);
    }
    work.charge_into_error(
        u64::try_from(edge_nodes.len()).map_err(|_| ResourceError::SizeOverflow)?,
    )?;
    let mut edge_bounds = Vec::with_capacity(edge_nodes.len());
    for &[start, end] in edge_nodes {
        work.charge_into_error(1)?;
        edge_bounds.push(outward_segment_bounds(
            points.get(start as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("point-contact edge start is unknown".into())
            })?,
            points.get(end as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("point-contact edge end is unknown".into())
            })?,
            work,
        )?);
    }
    let mut result = BTreeSet::new();
    let completion = for_each_overlapping_bounds_cross_pair_with_work(
        &point_bounds,
        &edge_bounds,
        work,
        |point_index, edge_index, work| {
            work.charge_into_error(1)?;
            let Some(vertex) = isolated_vertices.get(point_index).copied() else {
                return Err(GeometryErrorKind::Invalid(
                    "point-contact sweep returned an unknown point".into(),
                )
                .into());
            };
            let Some(edge) = edge_nodes.get(edge_index) else {
                return Err(GeometryErrorKind::Invalid(
                    "point-contact sweep returned an unknown edge".into(),
                )
                .into());
            };
            let [start, end] = *edge;
            let (Some(point), Some(start), Some(end)) = (
                points.get(vertex as usize),
                points.get(start as usize),
                points.get(end as usize),
            ) else {
                return Err(GeometryErrorKind::Invalid(
                    "point-contact graph row is outside its point inventory".into(),
                )
                .into());
            };
            if point_on_exact_segment_with_work(point, start, end, work)? {
                work.charge_into_error(1)?;
                result.insert((vertex, edge_index));
            }
            Ok(ControlFlow::<()>::Continue(()))
        },
    )?;
    debug_assert!(completion.is_continue());
    Ok(result)
}

/// Return the first offending pair without adding a contact to the graph.
pub(super) fn first_unrepresented_edge_contact<W: Work>(
    points: &[ExactChartPoint],
    edge_nodes: &[[u32; 2]],
    work: &mut W,
) -> Result<Option<[usize; 2]>> {
    work.charge_into_error(
        u64::try_from(edge_nodes.len()).map_err(|_| ResourceError::SizeOverflow)?,
    )?;
    let mut cached_point_bounds: Vec<Option<Bounds>> = vec![None; points.len()];
    let mut bounds = Vec::with_capacity(edge_nodes.len());
    for (edge, &[start_id, end_id]) in edge_nodes.iter().enumerate() {
        work.charge_into_error(1)?;
        let start = points
            .get(start_id as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("candidate edge start is unknown".into()))?;
        let end = points
            .get(end_id as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("candidate edge end is unknown".into()))?;
        #[cfg(test)]
        record_identity_attempt();
        let same_position = start_id == end_id || start.try_eq_with_work(end, work)?;
        #[cfg(test)]
        record_identity_complete();
        if same_position {
            return Ok(Some([edge, edge]));
        }
        let sb = if let Some(b) = cached_point_bounds
            .get(start_id as usize)
            .copied()
            .flatten()
        {
            b
        } else {
            let b = outward_bounds(start, work)?;
            if let Some(slot) = cached_point_bounds.get_mut(start_id as usize) {
                *slot = Some(b);
            }
            b
        };
        let eb = if let Some(b) = cached_point_bounds.get(end_id as usize).copied().flatten() {
            b
        } else {
            let b = outward_bounds(end, work)?;
            if let Some(slot) = cached_point_bounds.get_mut(end_id as usize) {
                *slot = Some(b);
            }
            b
        };
        bounds.push(Bounds::new_raw(
            sb.minx().min(eb.minx()),
            sb.miny().min(eb.miny()),
            sb.maxx().max(eb.maxx()),
            sb.maxy().max(eb.maxy()),
        ));
    }
    let check_pair = |left_index: usize,
                      right_index: usize,
                      work: &mut W|
     -> Result<ControlFlow<[usize; 2]>> {
        if left_index >= right_index {
            return Ok(ControlFlow::Continue(()));
        }
        work.charge_into_error(1)?;
        let (Some(&[left_start, left_end]), Some(&[right_start, right_end])) =
            (edge_nodes.get(left_index), edge_nodes.get(right_index))
        else {
            return Err(GeometryErrorKind::Invalid(
                "candidate edge sweep returned an unknown edge".into(),
            )
            .into());
        };
        let (
            Some(left_start_point),
            Some(left_end_point),
            Some(right_start_point),
            Some(right_end_point),
        ) = (
            points.get(left_start as usize),
            points.get(left_end as usize),
            points.get(right_start as usize),
            points.get(right_end as usize),
        )
        else {
            return Err(GeometryErrorKind::Invalid(
                "candidate edge endpoint is outside its point inventory".into(),
            )
            .into());
        };
        // Adjacent edges sharing one vertex can only collide via collinear
        // overlap; checking that directly avoids 4 orientation + 4 bounds tests.
        let shared = [left_start, left_end]
            .into_iter()
            .find(|vertex| [right_start, right_end].contains(vertex));
        if let Some(shared) = shared {
            let left_other = if left_start == shared {
                left_end
            } else {
                left_start
            };
            let right_other = if right_start == shared {
                right_end
            } else {
                right_start
            };
            if left_other == right_other {
                return Ok(ControlFlow::Break([left_index, right_index]));
            }
            let (Some(shared_point), Some(left_other_point), Some(right_other_point)) = (
                points.get(shared as usize),
                points.get(left_other as usize),
                points.get(right_other as usize),
            ) else {
                return Err(GeometryErrorKind::Invalid(
                    "candidate edge has no nonshared endpoint".into(),
                )
                .into());
            };
            if exact_orientation_with_work(shared_point, left_other_point, right_other_point, work)?
                != ExactSign::Zero
            {
                return Ok(ControlFlow::Continue(()));
            }
            let left_on_right = point_on_exact_segment_with_work(
                left_other_point,
                right_start_point,
                right_end_point,
                work,
            )?;
            let right_on_left = point_on_exact_segment_with_work(
                right_other_point,
                left_start_point,
                left_end_point,
                work,
            )?;
            return Ok(if left_on_right || right_on_left {
                ControlFlow::Break([left_index, right_index])
            } else {
                ControlFlow::Continue(())
            });
        }
        if exact_segments_intersect_with_work(
            left_start_point,
            left_end_point,
            right_start_point,
            right_end_point,
            work,
        )? {
            Ok(ControlFlow::Break([left_index, right_index]))
        } else {
            Ok(ControlFlow::Continue(()))
        }
    };
    let completion = if bounds.len() >= 8 {
        for_each_overlapping_bounds_pair_with_work(&bounds, work, check_pair)?
    } else {
        for_each_overlapping_bounds_cross_pair_with_work(&bounds, &bounds, work, check_pair)?
    };
    Ok(match completion {
        ControlFlow::Continue(()) => None,
        ControlFlow::Break(pair) => Some(pair),
    })
}
