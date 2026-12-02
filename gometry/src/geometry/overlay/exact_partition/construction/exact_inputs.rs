//! Exact endpoint admission and contacts for derived Cartesian inputs.
//!
//! The ordinary partition owns candidate traversal, construction handles,
//! compaction and atom aggregation. This facet supplies exact endpoint geometry
//! to that same flow; rounded coordinates are only candidate-index witnesses.

use std::collections::hash_map::Entry;

use super::{
    Axis, EndpointHandles, ExactDyadic, ExactSegmentInput, Forest, Ordering, PointArena, Result,
    Segment, Unmetered, XY, push_contact, round_ratio,
};
use crate::collections::HashMap;
use crate::geometry::PointKey;
use crate::geometry::graph::{RayPoints as _, RayPointsWithWork as _};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by;

/// Intern stored endpoints before joining genuinely identical constructed positions.
pub(super) fn endpoints(
    inputs: &[ExactSegmentInput],
    forest: &mut Forest<'_>,
    starts: &mut Vec<u32>,
    ends: &mut Vec<u32>,
) -> Result<()> {
    let mut stored = HashMap::with_hasher(crate::collections::collection_hash_state()?.clone());
    for pair in inputs {
        let mut push = |point: &[crate::geometry::ExactRational; 2]| {
            let rounded = XY::new(point[0].round()?, point[1].round()?);
            if point[0]
                .try_cmp(&crate::geometry::ExactRational::from_f64(rounded.x))?
                .is_eq()
                && point[1]
                    .try_cmp(&crate::geometry::ExactRational::from_f64(rounded.y))?
                    .is_eq()
            {
                return match stored.entry(PointKey::new(rounded)) {
                    Entry::Occupied(entry) => Ok(*entry.get()),
                    Entry::Vacant(entry) => {
                        let handle = forest.push_stored(rounded)?;
                        entry.insert(handle);
                        Ok(handle)
                    },
                };
            }
            let exact = homogeneous(point)?;
            forest.push_constructed(rounded, exact)
        };
        starts.push(push(&pair[0])?);
        ends.push(push(&pair[1])?);
    }
    drop(stored);
    let mut handles = starts
        .iter()
        .chain(ends.iter())
        .copied()
        .collect::<Vec<_>>();
    try_sort_by(&mut handles, |&a, &b| {
        let x = forest.points.compare_axis(a, b, Axis::X)?;
        if x.is_eq() {
            forest.points.compare_axis(a, b, Axis::Y)
        } else {
            Ok(x)
        }
    })?;
    for &[a, b] in handles.array_windows::<2>() {
        if forest.points.same_exact_point(a, b)? {
            forest.union(a, b)?;
        }
    }
    Ok(())
}

/// Outward candidate envelopes; their diagonals are not geometric carriers.
pub(super) fn candidate_pool(inputs: &[ExactSegmentInput]) -> Result<Vec<Segment>> {
    inputs
        .iter()
        .map(|[a, b]| {
            let [ax, ay] = [a[0].outward_bounds()?, a[1].outward_bounds()?];
            let [bx, by] = [b[0].outward_bounds()?, b[1].outward_bounds()?];
            Ok(Segment {
                start: XY::new(ax.0.min(bx.0), ay.0.min(by.0)),
                end: XY::new(ax.1.max(bx.1), ay.1.max(by.1)),
            })
        })
        .collect()
}

pub(super) fn is_point(pair: &ExactSegmentInput) -> Result<bool> {
    Ok(pair[0][0].try_cmp(&pair[1][0])?.is_eq() && pair[0][1].try_cmp(&pair[1][1])?.is_eq())
}

/// Sort on a genuinely varying exact axis, including rounded-constant proxies.
pub(super) fn order_along<T: Copy>(
    points: &PointArena<'_>,
    endpoints: [u32; 2],
    items: &mut [T],
    point: impl Fn(T) -> u32,
    equal: impl FnMut(T, T) -> Result<()>,
) -> Result<()> {
    let [a, b] = endpoints;
    let x = points.compare_axis(a, b, Axis::X)?;
    let (axis, direction) = if x.is_eq() {
        (Axis::Y, points.compare_axis(a, b, Axis::Y)?)
    } else {
        (Axis::X, x)
    };
    points.sort_by_axis_with_work(items, axis, point, equal, &mut Unmetered)?;
    if direction.is_gt() {
        items.reverse();
    }
    Ok(())
}

/// Classify exact carriers while using the existing forest/contact columns.
#[expect(
    clippy::indexing_slicing,
    reason = "candidate input IDs address aligned endpoint columns"
)]
pub(super) fn classify(
    left: usize,
    right: usize,
    handles: &EndpointHandles<'_>,
    contacts: &mut Vec<(u32, u32)>,
    forest: &mut Forest<'_>,
) -> Result<bool> {
    let [a, b] = [handles.start[left], handles.end[left]];
    let [c, d] = [handles.start[right], handles.end[right]];
    let signs = [
        forest.points.orientation(a, b, c)?,
        forest.points.orientation(a, b, d)?,
        forest.points.orientation(c, d, a)?,
        forest.points.orientation(c, d, b)?,
    ];
    let mut touched = false;
    for (node, edge, index, side) in [
        (c, [a, b], left, signs[0]),
        (d, [a, b], left, signs[1]),
        (a, [c, d], right, signs[2]),
        (b, [c, d], right, signs[3]),
    ] {
        if side == ExactSign::Zero && between(&forest.points, edge, node)? {
            push_contact(contacts, index, node)?;
            touched = true;
        }
    }
    if touched {
        return Ok(signs.iter().all(|&sign| sign == ExactSign::Zero));
    }
    let opposite = |a, b| {
        matches!(
            (a, b),
            (ExactSign::Positive, ExactSign::Negative) | (ExactSign::Negative, ExactSign::Positive)
        )
    };
    if opposite(signs[0], signs[1]) && opposite(signs[2], signs[3]) {
        let exact = {
            let pa = forest.points.exact(a)?;
            let pb = forest.points.exact(b)?;
            let pc = forest.points.exact(c)?;
            let pd = forest.points.exact(d)?;
            let first = ExactDyadic::cross3(pa.as_ref(), pb.as_ref())?;
            let second = ExactDyadic::cross3(pc.as_ref(), pd.as_ref())?;
            ExactDyadic::cross3(&first, &second)?
        };
        let point = XY::new(
            round_ratio(&exact[0], &exact[2])?,
            round_ratio(&exact[1], &exact[2])?,
        );
        let node = forest.push_constructed(point, exact)?;
        push_contact(contacts, left, node)?;
        push_contact(contacts, right, node)?;
    }
    Ok(false)
}

fn between(points: &PointArena<'_>, [a, b]: [u32; 2], node: u32) -> Result<bool> {
    for axis in [Axis::X, Axis::Y] {
        let direction = points.compare_axis(a, b, axis)?;
        let first = points.compare_axis(node, a, axis)?;
        let last = points.compare_axis(node, b, axis)?;
        if match direction {
            Ordering::Less => first.is_lt() || last.is_gt(),
            Ordering::Greater => first.is_gt() || last.is_lt(),
            Ordering::Equal => !first.is_eq(),
        } {
            return Ok(false);
        }
    }
    Ok(true)
}

fn homogeneous(point: &[crate::geometry::ExactRational; 2]) -> Result<[ExactDyadic; 3]> {
    let (x, xw) = point[0].parts();
    let (y, yw) = point[1].parts();
    Ok([x.try_product(yw)?, y.try_product(xw)?, xw.try_product(yw)?])
}
