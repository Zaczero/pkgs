//! All-use Cartesian construction nominations for the existing joint drawing.
//!
//! A common point satisfies every supplied cell and exact pin. It remains a
//! nomination: only rebuilding the complete drawing can admit its atoms, uses,
//! fans and row faces. This owner never supplies a coordinate-family model.

use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::space_conversion::cartesian::CartesianConstructionConstraint;

type Position = [ExactRational; 2];

/// Local intersection outcome, independently of complete drawing admission.
pub(super) enum CommonPosition {
    /// The complete supplied constraints permit this deterministic candidate.
    Nomination(Position),
    /// Supplied exact pins/cells have no common point; keep the uses distinct.
    Distinct,
    /// At least one use has no qualified construction facts.
    Unavailable,
}

/// A closed rational halfplane whose inward normal is not zero.
struct HalfPlane<'cell> {
    origin: &'cell Position,
    normal: Position,
}

impl HalfPlane<'_> {
    fn value(&self, point: &Position) -> Result<ExactRational> {
        point[0]
            .try_subtract(&self.origin[0])?
            .try_product(&self.normal[0])?
            .try_add(
                &point[1]
                    .try_subtract(&self.origin[1])?
                    .try_product(&self.normal[1])?,
            )
    }
}

/// Rank-zero cells are literal pins; no normal or orientation is needed.
fn point_cell([first, rest @ ..]: &[Position; 4]) -> Option<&Position> {
    rest.iter().all(|point| point == first).then_some(first)
}

fn negate(value: &Position) -> Result<Position> {
    Ok([
        ExactRational::zero().try_subtract(&value[0])?,
        ExactRational::zero().try_subtract(&value[1])?,
    ])
}

fn difference(to: &Position, from: &Position) -> Result<Position> {
    Ok([to[0].try_subtract(&from[0])?, to[1].try_subtract(&from[1])?])
}

fn compare(a: &Position, b: &Position) -> Result<std::cmp::Ordering> {
    let x = a[0].try_cmp(&b[0])?;
    if x.is_eq() {
        a[1].try_cmp(&b[1])
    } else {
        Ok(x)
    }
}

/// The oriented boundaries of a nonpoint cell, including rank-one segments.
fn half_planes(vertices: &[Position; 4]) -> Result<[HalfPlane<'_>; 4]> {
    let [first, second, _, last] = vertices;
    let a = difference(second, first)?;
    let b = difference(last, first)?;
    let orientation = a[0]
        .try_product(&b[1])?
        .try_subtract(&a[1].try_product(&b[0])?)?;
    if orientation.is_zero() {
        let (mut first, mut last) = (first, first);
        for point in vertices.iter().skip(1) {
            if compare(point, first)?.is_lt() {
                first = point;
            }
            if compare(point, last)?.is_gt() {
                last = point;
            }
        }
        debug_assert!(first != last, "point cells are handled before clipping");
        let along = difference(last, first)?;
        let across = [
            ExactRational::zero().try_subtract(&along[1])?,
            along[0].clone(),
        ];
        let reverse_across = negate(&across)?;
        let reverse_along = negate(&along)?;
        return Ok([
            HalfPlane {
                origin: first,
                normal: across,
            },
            HalfPlane {
                origin: first,
                normal: reverse_across,
            },
            HalfPlane {
                origin: first,
                normal: along,
            },
            HalfPlane {
                origin: last,
                normal: reverse_along,
            },
        ]);
    }
    let reverse = orientation.try_cmp(&ExactRational::zero())?.is_lt();
    let [a, b, c, d] = vertices.each_ref();
    let [ab, bc, cd, da] = [(a, b), (b, c), (c, d), (d, a)].map(|(from, to)| -> Result<_> {
        let direction = difference(to, from)?;
        let mut normal = [
            ExactRational::zero().try_subtract(&direction[1])?,
            direction[0].clone(),
        ];
        if reverse {
            normal = negate(&normal)?;
        }
        Ok(HalfPlane {
            origin: from,
            normal,
        })
    });
    Ok([ab?, bc?, cd?, da?])
}

fn contains(vertices: &[Position; 4], point: &Position) -> Result<bool> {
    if let Some(expected) = point_cell(vertices) {
        return Ok(point == expected);
    }
    for plane in half_planes(vertices)? {
        if plane.value(point)?.try_cmp(&ExactRational::zero())?.is_lt() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Clip a convex closed point/segment/polygon without changing its correlations.
fn clip(input: &[Position], plane: &HalfPlane<'_>, output: &mut Vec<Position>) -> Result<()> {
    output.clear();
    output.reserve(input.len().saturating_add(1));
    for (from, to) in input
        .iter()
        .zip(input.iter().cycle().skip(1))
        .take(input.len())
    {
        let a = plane.value(from)?;
        let b = plane.value(to)?;
        let a_inside = !a.try_cmp(&ExactRational::zero())?.is_lt();
        let b_inside = !b.try_cmp(&ExactRational::zero())?.is_lt();
        if a_inside {
            output.push(from.clone());
        }
        if a_inside != b_inside {
            let parameter = a.try_quotient(&a.try_subtract(&b)?)?;
            output.push(interpolate_rational_segment(
                &[from.clone(), to.clone()],
                &parameter,
            )?);
        }
    }
    output.dedup();
    if output.len() > 1 && output.first() == output.last() {
        output.pop();
    }
    Ok(())
}

/// Intersect EVERY actual incident-use constraint, never pairwise near chains.
///
/// Exact-affine sites cannot move. An admitted cell is consumed as its complete
/// correlated set. A result does not establish source intervals, order, sides,
/// fields, or the existence of one consistent assignment for the entire drawing.
pub(super) fn common_position(
    constraints: &[CartesianConstructionConstraint<'_>],
) -> Result<CommonPosition> {
    use CartesianConstructionConstraint::{Cell, Pinned, Unavailable};
    let mut pinned = None;
    let mut unavailable = constraints.is_empty();
    for constraint in constraints {
        let point = match constraint {
            Pinned(point) => Some(*point),
            Cell(cell) => point_cell(cell.vertices()),
            Unavailable => {
                unavailable = true;
                None
            },
        };
        if let Some(point) = point {
            if pinned.is_some_and(|previous| previous != point) {
                return Ok(CommonPosition::Distinct);
            }
            pinned = Some(point);
        }
    }
    if let Some(point) = pinned {
        for constraint in constraints {
            if let Cell(cell) = constraint
                && !contains(cell.vertices(), point)?
            {
                return Ok(CommonPosition::Distinct);
            }
        }
        return Ok(if unavailable {
            CommonPosition::Unavailable
        } else {
            CommonPosition::Nomination(point.clone())
        });
    }
    if unavailable {
        return Ok(CommonPosition::Unavailable);
    }
    let mut current = Vec::new();
    let mut scratch = Vec::new();
    for constraint in constraints {
        let Cell(cell) = constraint else {
            unreachable!("pins and unavailable facts were handled above");
        };
        if current.is_empty() {
            current.extend_from_slice(cell.vertices());
            continue;
        }
        for plane in half_planes(cell.vertices())? {
            clip(&current, &plane, &mut scratch)?;
            std::mem::swap(&mut current, &mut scratch);
            if current.is_empty() {
                return Ok(CommonPosition::Distinct);
            }
        }
    }
    let mut chosen = current
        .first()
        .expect("nonempty constraints retain a candidate");
    for point in current.iter().skip(1) {
        if compare(point, chosen)?.is_lt() {
            chosen = point;
        }
    }
    Ok(CommonPosition::Nomination(chosen.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space_conversion::cartesian::CartesianConstructionCell;

    fn point(x: f64, y: f64) -> Position {
        [x, y].map(ExactRational::from_f64)
    }

    fn cell(vertices: [[f64; 2]; 4]) -> CartesianConstructionCell {
        CartesianConstructionCell::from_admitted(vertices.map(|[x, y]| point(x, y)))
    }

    #[test]
    fn all_use_intersection_rejects_pairwise_success_without_a_common_point() {
        let cells = [
            cell([[0.0, 0.0], [1.0, 0.0], [1.0, 3.0], [0.0, 3.0]]),
            cell([[0.0, 0.0], [3.0, 0.0], [3.0, 1.0], [0.0, 1.0]]),
            cell([[0.25, 2.25], [2.25, 0.25], [3.25, 1.25], [1.25, 3.25]]),
        ];
        for [a, b] in [[0, 1], [0, 2], [1, 2]] {
            assert!(matches!(
                common_position(&[
                    CartesianConstructionConstraint::Cell(&cells[a]),
                    CartesianConstructionConstraint::Cell(&cells[b]),
                ])
                .unwrap(),
                CommonPosition::Nomination(_)
            ));
        }
        assert!(matches!(
            common_position(&cells.each_ref().map(CartesianConstructionConstraint::Cell,)).unwrap(),
            CommonPosition::Distinct
        ));
    }

    #[test]
    fn exact_pins_and_affine_correlation_are_not_axis_box_permissions() {
        let cell = cell([[0.0, 0.0], [2.0, 0.0], [4.0, 2.0], [2.0, 2.0]]);
        let outside = point(0.0, 2.0);
        assert!(matches!(
            common_position(&[
                CartesianConstructionConstraint::Cell(&cell),
                CartesianConstructionConstraint::Pinned(&outside),
            ])
            .unwrap(),
            CommonPosition::Distinct
        ));
        let inside = point(2.0, 1.0);
        let CommonPosition::Nomination(chosen) = common_position(&[
            CartesianConstructionConstraint::Cell(&cell),
            CartesianConstructionConstraint::Pinned(&inside),
        ])
        .unwrap() else {
            panic!("the pin belongs to the actual correlated cell");
        };
        assert_eq!(chosen, inside);
        let mut reversed = cell.vertices().clone();
        reversed.reverse();
        let reversed = CartesianConstructionCell::from_admitted(reversed);
        assert!(matches!(
            common_position(&[
                CartesianConstructionConstraint::Cell(&reversed),
                CartesianConstructionConstraint::Pinned(&inside),
            ])
            .unwrap(),
            CommonPosition::Nomination(_)
        ));
        let different = [
            inside[0]
                .try_add(&ExactRational::from_f64(2.0_f64.powi(-60)))
                .unwrap(),
            inside[1].clone(),
        ];
        assert!(matches!(
            common_position(&[
                CartesianConstructionConstraint::Cell(&cell),
                CartesianConstructionConstraint::Pinned(&inside),
                CartesianConstructionConstraint::Pinned(&different),
            ])
            .unwrap(),
            CommonPosition::Distinct
        ));
        assert!(matches!(
            common_position(&[
                CartesianConstructionConstraint::Pinned(&inside),
                CartesianConstructionConstraint::Unavailable,
            ])
            .unwrap(),
            CommonPosition::Unavailable
        ));
    }

    #[test]
    fn point_cell_pins_an_intersection_with_a_degenerate_segment() {
        use CartesianConstructionConstraint::Cell;
        let segment = cell([[0.0, 0.0], [2.0, 0.0], [2.0, 0.0], [0.0, 0.0]]);
        let on_segment = cell([[1.0, 0.0]; 4]);
        let disjoint = cell([[1.0, 1.0]; 4]);
        let CommonPosition::Nomination(chosen) =
            common_position(&[Cell(&segment), Cell(&on_segment)]).unwrap()
        else {
            panic!("the singleton pins its actual intersection");
        };
        assert_eq!(chosen, point(1.0, 0.0));
        assert!(matches!(
            common_position(&[Cell(&segment), Cell(&disjoint)]).unwrap(),
            CommonPosition::Distinct
        ));
    }

    #[test]
    fn degenerate_cells_and_closed_shared_boundaries_retain_exact_candidates() {
        let horizontal = cell([[0.0, 0.0], [2.0, 0.0], [2.0, 0.0], [0.0, 0.0]]);
        let vertical = cell([[1.0, -1.0], [1.0, 1.0], [1.0, 1.0], [1.0, -1.0]]);
        let CommonPosition::Nomination(chosen) = common_position(&[
            CartesianConstructionConstraint::Cell(&horizontal),
            CartesianConstructionConstraint::Cell(&vertical),
        ])
        .unwrap() else {
            panic!("the source-owned segments meet at one exact site");
        };
        assert_eq!(chosen, point(1.0, 0.0));
        let left = cell([[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0]]);
        let right = cell([[1.0, 0.0], [2.0, 0.0], [2.0, 1.0], [1.0, 1.0]]);
        let CommonPosition::Nomination(chosen) = common_position(&[
            CartesianConstructionConstraint::Cell(&left),
            CartesianConstructionConstraint::Cell(&right),
        ])
        .unwrap() else {
            panic!("the closed construction convention includes the shared edge");
        };
        assert_eq!(chosen[0], ExactRational::one());
        assert!(chosen[1].try_cmp(&ExactRational::zero()).unwrap().is_ge());
        assert!(chosen[1].try_cmp(&ExactRational::one()).unwrap().is_le());
    }
}
