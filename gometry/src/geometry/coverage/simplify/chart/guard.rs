//! Live affine Chart interactions with exact symbolic native-bank topology.
//!
//! The R-tree encloses physical longitude aliases conservatively. Refinement
//! uses encoded binary64 sites plus exact integer-period lifts, never rounded
//! lifted coordinates. Candidate sweeps stay away from pinned cuts and poles.

use std::cmp::Ordering;

use rstar::{AABB, RTree, RTreeObject};

use crate::error::Result;
use crate::geometry::topology::ChartCoverageInterface;
use crate::geometry::{ExactDyadic, Point};

type Site = [ExactDyadic; 2];

/// A live directed curve and its immutable removal identity.
#[derive(Clone, Copy)]
pub(super) struct Arc {
    id: usize,
    nodes: [u32; 2],
    points: [Point; 2],
    turns: [u8; 2],
    bounds: AABB<[f64; 2]>,
}

impl PartialEq for Arc {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl RTreeObject for Arc {
    type Envelope = AABB<[f64; 2]>;
    fn envelope(&self) -> Self::Envelope {
        self.bounds
    }
}

/// Operation-local current curves, attached to the original native identities.
pub(super) struct Guard {
    arcs: RTree<Arc>,
    period: ExactDyadic,
    next_id: usize,
}

impl Guard {
    pub(super) fn new(interfaces: &[ChartCoverageInterface], period: f64) -> (Self, Vec<Arc>) {
        let longitude = [-period * 0.5, period * 0.5];
        let entries = interfaces
            .iter()
            .enumerate()
            .map(|(id, interface)| {
                Arc::new(
                    id,
                    interface.nodes,
                    interface.curve.points,
                    interface.curve.turns,
                    (interface.curve.turns[0] != interface.curve.turns[1]).then_some(longitude),
                )
            })
            .collect::<Vec<_>>();
        (
            Self {
                arcs: RTree::bulk_load(entries.clone()),
                period: ExactDyadic::from_f64(period),
                next_id: entries.len(),
            },
            entries,
        )
    }

    /// Commit only a contact-free complete current sweep, excluding its two uses.
    pub(super) fn try_replace(
        &mut self,
        nodes: [u32; 3],
        points: [Point; 3],
        old: &[Arc; 2],
    ) -> Result<Option<Arc>> {
        let Some((first, first_turn)) = old[0].endpoint(nodes[0]) else {
            return Ok(None);
        };
        let Some((middle, middle_turn)) = old[0].endpoint(nodes[1]) else {
            return Ok(None);
        };
        let Some((other_middle, other_turn)) = old[1].endpoint(nodes[1]) else {
            return Ok(None);
        };
        let Some((last, last_turn)) = old[1].endpoint(nodes[2]) else {
            return Ok(None);
        };
        // A shortcut may only use a single actual native bank. In particular,
        // a common physical seam node is not proof that its ports coincide.
        if [first_turn, middle_turn, other_turn, last_turn]
            .iter()
            .any(|&turn| turn != first_turn)
            || [first, middle, last]
                .iter()
                .zip(points)
                .any(|(port, point)| !crate::geometry::same_point(*port, point))
            || !crate::geometry::same_point(middle, other_middle)
        {
            return Ok(None);
        }
        let triangle = [
            site(points[0], 0, &self.period)?,
            site(points[1], 0, &self.period)?,
            site(points[2], 0, &self.period)?,
        ];
        if triangle[0] == triangle[2] {
            return Ok(None);
        }
        if orientation(&triangle[0], &triangle[1], &triangle[2])? == Ordering::Equal
            && !on_segment(&triangle[1], &triangle[0], &triangle[2])
        {
            return Ok(None);
        }
        let bounds = AABB::from_corners(
            [
                points
                    .iter()
                    .map(|point| point.x)
                    .fold(f64::INFINITY, f64::min),
                points
                    .iter()
                    .map(|point| point.y)
                    .fold(f64::INFINITY, f64::min),
            ],
            [
                points
                    .iter()
                    .map(|point| point.x)
                    .fold(f64::NEG_INFINITY, f64::max),
                points
                    .iter()
                    .map(|point| point.y)
                    .fold(f64::NEG_INFINITY, f64::max),
            ],
        );
        for other in self.arcs.locate_in_envelope_intersecting(bounds) {
            if old.contains(other) {
                continue;
            }
            let ends = [
                site(other.points[0], other.turns[0], &self.period)?,
                site(other.points[1], other.turns[1], &self.period)?,
            ];
            let lo = other.turns[0].min(other.turns[1]);
            let hi = other.turns[0].max(other.turns[1]);
            for turn in lo..=hi {
                let shift = self
                    .period
                    .try_product(&ExactDyadic::from_i64(i64::from(turn)))?;
                let lifted = [
                    translated(&triangle[0], &shift)?,
                    translated(&triangle[1], &shift)?,
                    translated(&triangle[2], &shift)?,
                ];
                let [a, b, c] = lifted.each_ref();
                let retained = [nodes[0], nodes[2]];
                let allowed = [a, c];
                for (point, node) in ends.iter().zip(other.nodes) {
                    if inside(point, [a, b, c])? && !permitted(point, node, retained, allowed) {
                        return Ok(None);
                    }
                }
                for edge in [[a, b], [b, c], [c, a]] {
                    if !safe_contact(edge, &ends, other.nodes, retained, allowed)? {
                        return Ok(None);
                    }
                }
            }
        }
        let replacement = Arc::new(
            self.next_id,
            [nodes[0], nodes[2]],
            [points[0], points[2]],
            [first_turn, first_turn],
            None,
        );
        self.next_id = self.next_id.wrapping_add(1);
        for arc in old {
            self.arcs
                .remove(arc)
                .expect("the replaced native use remains live");
        }
        self.arcs.insert(replacement);
        Ok(Some(replacement))
    }
}

impl Arc {
    fn endpoint(&self, node: u32) -> Option<(Point, u8)> {
        self.nodes
            .into_iter()
            .zip(self.points.into_iter().zip(self.turns))
            .find_map(|(candidate, encoded)| (candidate == node).then_some(encoded))
    }

    fn new(
        id: usize,
        nodes: [u32; 2],
        points: [Point; 2],
        turns: [u8; 2],
        longitude: Option<[f64; 2]>,
    ) -> Self {
        let [a, b] = points;
        let [west, east] = longitude.unwrap_or_else(|| [a.x.min(b.x), a.x.max(b.x)]);
        Self {
            id,
            nodes,
            points,
            turns,
            bounds: AABB::from_corners([west, a.y.min(b.y)], [east, a.y.max(b.y)]),
        }
    }
}

fn translated(point: &Site, shift: &ExactDyadic) -> Result<Site> {
    Ok([
        ExactDyadic::try_add_refs(&point[0], shift)?,
        point[1].clone(),
    ])
}

fn site(point: Point, turn: u8, period: &ExactDyadic) -> Result<Site> {
    Ok([
        ExactDyadic::from_f64(point.x)
            .try_add(period.try_product(&ExactDyadic::from_i64(i64::from(turn)))?)?,
        ExactDyadic::from_f64(point.y),
    ])
}

fn orientation(a: &Site, b: &Site, c: &Site) -> Result<Ordering> {
    let bx = ExactDyadic::try_subtract_refs(&b[0], &a[0])?;
    let by = ExactDyadic::try_subtract_refs(&b[1], &a[1])?;
    let cx = ExactDyadic::try_subtract_refs(&c[0], &a[0])?;
    let cy = ExactDyadic::try_subtract_refs(&c[1], &a[1])?;
    Ok(bx
        .try_product(&cy)?
        .try_subtract(by.try_product(&cx)?)?
        .cmp(&ExactDyadic::zero()))
}

fn on_segment(point: &Site, a: &Site, b: &Site) -> bool {
    point.iter().zip(a).zip(b).all(|((p, a), b)| {
        (a.cmp(p).is_le() && p.cmp(b).is_le()) || (b.cmp(p).is_le() && p.cmp(a).is_le())
    })
}

fn inside(point: &Site, triangle: [&Site; 3]) -> Result<bool> {
    let [a, b, c] = triangle;
    if orientation(a, b, c)? == Ordering::Equal {
        return Ok(
            orientation(a, b, point)? == Ordering::Equal && on_segment(point, a, b)
                || orientation(b, c, point)? == Ordering::Equal && on_segment(point, b, c),
        );
    }
    let sides = [
        orientation(a, b, point)?,
        orientation(b, c, point)?,
        orientation(c, a, point)?,
    ];
    Ok(sides.iter().all(|side| !side.is_lt()) || sides.iter().all(|side| !side.is_gt()))
}

fn permitted(point: &Site, node: u32, retained: [u32; 2], allowed: [&Site; 2]) -> bool {
    retained
        .into_iter()
        .zip(allowed)
        .any(|(id, site)| node == id && point == site)
}

fn safe_contact(
    edge: [&Site; 2],
    other: &[Site; 2],
    nodes: [u32; 2],
    retained: [u32; 2],
    allowed: [&Site; 2],
) -> Result<bool> {
    let [a, b] = edge;
    let [c, d] = other;
    let [c_side, d_side, a_side, b_side] = [
        orientation(a, b, c)?,
        orientation(a, b, d)?,
        orientation(c, d, a)?,
        orientation(c, d, b)?,
    ];
    if [c_side, d_side, a_side, b_side]
        .iter()
        .all(|side| side.is_eq())
    {
        let ([ax, ay], [bx, by], [cx, cy], [dx, dy]) = (a, b, c, d);
        let [a, b, c, d] = if ax == bx {
            [ay, by, cy, dy]
        } else {
            [ax, bx, cx, dx]
        };
        let [low, high] = if a.cmp(b).is_le() { [a, b] } else { [b, a] };
        let [other_low, other_high] = if c.cmp(d).is_le() { [c, d] } else { [d, c] };
        let overlap_low = if low.cmp(other_low).is_ge() {
            low
        } else {
            other_low
        };
        let overlap_high = if high.cmp(other_high).is_le() {
            high
        } else {
            other_high
        };
        if overlap_low.cmp(overlap_high).is_lt() {
            return Ok(false);
        }
    } else if !c_side.is_eq()
        && !d_side.is_eq()
        && c_side != d_side
        && !a_side.is_eq()
        && !b_side.is_eq()
        && a_side != b_side
    {
        return Ok(false);
    }
    for ((p, node), orientation) in other.iter().zip(nodes).zip([c_side, d_side]) {
        if orientation.is_eq() && on_segment(p, a, b) && !permitted(p, node, retained, allowed) {
            return Ok(false);
        }
    }
    for (p, orientation) in edge.into_iter().zip([a_side, b_side]) {
        if orientation.is_eq()
            && on_segment(p, c, d)
            && !other
                .iter()
                .zip(nodes)
                .any(|(point, node)| point == p && permitted(point, node, retained, allowed))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::NativeChartCurve;

    fn interface(
        nodes: [u32; 2],
        points: [Point; 2],
        turns: [u8; 2],
        dart: u32,
    ) -> ChartCoverageInterface {
        ChartCoverageInterface {
            curve: NativeChartCurve {
                points,
                turns,
                areal: true,
                dart,
            },
            nodes,
            rows: [Some(0), None],
        }
    }

    #[test]
    fn nonrepresentable_period_lifts_do_not_erase_a_separated_curve() {
        let epsilon = 1.0e-15;
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(epsilon, 0.5),
            Point::new_raw_xy(0.0, 1.0),
        ];
        let interfaces = [
            interface([0, 1], [points[0], points[1]], [0, 0], 0),
            interface([1, 2], [points[1], points[2]], [0, 0], 2),
            interface(
                [3, 4],
                [
                    Point::new_raw_xy(-epsilon, 1.5),
                    Point::new_raw_xy(3.0 * epsilon, 0.5),
                ],
                [1, 1],
                4,
            ),
        ];
        // Rounding lifted longitudes to binary64 would collapse these distinct
        // X coordinates onto 360 and report a false collinear overlap.
        let (mut guard, entries) = Guard::new(&interfaces, 360.0);
        assert!(
            guard
                .try_replace([0, 1, 2], points, &[entries[0], entries[1]])
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_curve_inside_the_same_exact_periodic_sweep_blocks_removal() {
        let epsilon = 1.0e-15;
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(epsilon, 0.5),
            Point::new_raw_xy(0.0, 1.0),
        ];
        let interfaces = [
            interface([0, 1], [points[0], points[1]], [0, 0], 0),
            interface([1, 2], [points[1], points[2]], [0, 0], 2),
            interface(
                [3, 4],
                [
                    Point::new_raw_xy(epsilon * 0.5, 0.4),
                    Point::new_raw_xy(epsilon * 0.5, 0.6),
                ],
                [1, 1],
                4,
            ),
        ];
        let (mut guard, entries) = Guard::new(&interfaces, 360.0);
        assert!(
            guard
                .try_replace([0, 1, 2], points, &[entries[0], entries[1]])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn replacement_retains_the_common_seam_bank_and_rejects_a_bank_transition() {
        let points = [
            Point::new_raw_xy(-180.0, 0.0),
            Point::new_raw_xy(-180.0, 4.0),
            Point::new_raw_xy(-180.0, 6.0),
            Point::new_raw_xy(-180.0, 10.0),
        ];
        let interfaces = [
            interface([0, 1], [points[0], points[1]], [1, 1], 0),
            interface([1, 2], [points[1], points[2]], [1, 1], 2),
            interface([2, 3], [points[2], points[3]], [1, 1], 4),
        ];
        let (mut guard, entries) = Guard::new(&interfaces, 360.0);
        let first = guard
            .try_replace([0, 1, 2], [points[0], points[1], points[2]], &[
                entries[0], entries[1],
            ])
            .unwrap()
            .expect("a same-bank seam station can be removed");
        assert_eq!(first.turns, [1, 1]);
        assert!(
            guard
                .try_replace([0, 2, 3], [points[0], points[2], points[3]], &[
                    first, entries[2],
                ])
                .unwrap()
                .is_some()
        );

        let transition = [
            interface([0, 1], [points[0], points[1]], [0, 1], 0),
            interface([1, 2], [points[1], points[2]], [1, 1], 2),
        ];
        let (mut guard, entries) = Guard::new(&transition, 360.0);
        assert!(
            guard
                .try_replace([0, 1, 2], [points[0], points[1], points[2]], &[
                    entries[0], entries[1],
                ])
                .unwrap()
                .is_none()
        );
    }
}
