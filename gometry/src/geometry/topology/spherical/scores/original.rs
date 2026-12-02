//! Original geometry for the shared boundary integral and geometric score ties.
//!
//! Exact directions settle runs, longitude branches and canonical plane cuts.
//! Their numerical nominations supply only physical integral magnitudes.

use std::cmp::Ordering;

use super::{RegionScores, ScoreGeometry, numerical_angle};
use crate::error::Result;
use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::topology::spherical::atoms::NativeAtoms;
use crate::geometry::topology::spherical::boundary::boundary_runs_with;
use crate::geometry::topology::spherical::cells::OriginalCells;
use crate::geometry::topology::spherical::decomposition::ComputationalView;
use crate::geometry::topology::spherical::world::WorldCells;

const X: [f64; 3] = [1.0, 0.0, 0.0];
const Y: [f64; 3] = [0.0, 1.0, 0.0];
const Z: [f64; 3] = [0.0, 0.0, 1.0];

/// Exact geometric key borrowed from one original event catalogue.
///
/// Comparison is fallible because it belongs to the original predicate owner.
/// Neither source ordinals nor numerical ray encodings determine the ordering.
pub(in crate::geometry::topology::spherical) struct OriginalSelectionKey<'a> {
    full: bool,
    boundary: Vec<OriginalBoundaryKey<'a>>,
}

/// Coordinate-plane intersections identify the unoriented supporting plane;
/// its first nonzero normal sign retains travel orientation. Every nonzero
/// plane has at least two distinct coordinate-plane intersection lines.
struct OriginalBoundaryKey<'a> {
    cuts: [Option<Direction<'a>>; 3],
    positive: bool,
    ends: Option<[Direction<'a>; 2]>,
}

impl ScoreGeometry for OriginalCells {
    /// Negative-Y half-plane; the negative X axis belongs to principal +pi.
    type BranchSite = bool;

    fn computation(&self) -> ComputationalView<'_> {
        self.atlas.computation()
    }

    fn semantic_world(&self) -> &WorldCells {
        &self.atlas.semantic
    }

    fn semantic_atoms(&self) -> &NativeAtoms {
        self.atlas.events().atoms()
    }

    fn ray(&self, node: u32) -> Result<[f64; 3]> {
        let [x, y, z] = self
            .atlas
            .events()
            .predicates()
            .approximate_direction(self.atlas.direction(node))?;
        // Original nominations are homogeneous, scaled by their largest
        // component. The physical boundary integrator requires unit rays.
        let norm = (x * x + y * y + z * z).sqrt();
        Ok([x / norm, y / norm, z / norm])
    }

    fn continues(&self, a: u32, b: u32, c: u32) -> Result<bool> {
        continues(
            self.atlas.events().predicates(),
            self.atlas.direction(a),
            self.atlas.direction(b),
            self.atlas.direction(c),
        )
    }

    fn branch_site(&self, node: u32) -> Result<bool> {
        lower(self.atlas.events().predicates(), self.atlas.direction(node))
    }

    fn branch(&self, [a, b]: [u32; 2], [first, last]: [&bool; 2], _angle: f64) -> Result<i64> {
        let predicates = self.atlas.events().predicates();
        let [a, b] = [a, b].map(|node| self.atlas.direction(node));
        let turn = predicates.orientation(a, b, Direction::Native(Z))?;
        Ok(match (*first, *last, turn) {
            (true, false, ExactSign::Negative) => -1,
            (false, true, ExactSign::Positive) => 1,
            _ => 0,
        })
    }

    fn angle(&self, a: u32, b: u32) -> Result<f64> {
        let predicates = self.atlas.events().predicates();
        let [first, last] = [a, b].map(|node| self.atlas.direction(node));
        // The south scaffold never contains a pole. Its projected cross sign,
        // including the zero/antipodal case, is an original predicate.
        Ok(
            match predicates.orientation(first, last, Direction::Native(Z))? {
                ExactSign::Negative => -numerical_angle(self.ray(a)?, self.ray(b)?)?.abs(),
                ExactSign::Positive => numerical_angle(self.ray(a)?, self.ray(b)?)?.abs(),
                ExactSign::Zero => {
                    if predicates.cross_dot(
                        first,
                        Direction::Native(Z),
                        last,
                        Direction::Native(Z),
                    )? == ExactSign::Negative
                    {
                        let positive = lower(predicates, first)?
                            || (!lower(predicates, last)?
                                && predicates.dot(first, Direction::Native(X))?
                                    == ExactSign::Positive);
                        if positive {
                            std::f64::consts::PI
                        } else {
                            -std::f64::consts::PI
                        }
                    } else {
                        0.0
                    }
                },
            },
        )
    }
}

fn lower(predicates: &Predicates, direction: Direction<'_>) -> Result<bool> {
    // Canonical principal longitude puts the negative X axis at +pi.
    Ok(predicates.dot(direction, Direction::Native(Y))? == ExactSign::Negative)
}

fn continues(
    predicates: &Predicates,
    a: Direction<'_>,
    b: Direction<'_>,
    c: Direction<'_>,
) -> Result<bool> {
    Ok(predicates.orientation(a, b, c)? == ExactSign::Zero
        && predicates.cross_dot(a, b, b, c)? == ExactSign::Positive)
}

impl<'a> RegionScores<'a, OriginalCells> {
    /// Index the original atlas's retained south-chart scaffold once.
    pub(in crate::geometry::topology::spherical) fn original(
        cells: &'a OriginalCells,
    ) -> Result<Self> {
        Self::build(cells)
    }

    /// Canonical selected runs, independent of source order and subdivisions.
    pub(in crate::geometry::topology::spherical) fn key(
        &self,
        spans: &[usize],
        selected: impl Fn(u32) -> bool,
    ) -> Result<OriginalSelectionKey<'a>> {
        let events = self.cells.atlas.events();
        let predicates = events.predicates();
        let (spans, edges): (Vec<_>, Vec<_>) = self.selected_boundary(spans, &selected).unzip();
        let runs = boundary_runs_with(&edges, |a, b, c| {
            continues(
                predicates,
                events.direction(a),
                events.direction(b),
                events.direction(c),
            )
        })?;
        let mut boundary = Vec::with_capacity(runs.len());
        for run in runs {
            let (&span, &edge) = spans
                .get(run.first)
                .zip(edges.get(run.first))
                .expect("run starts at a span and edge from the same selected boundary");
            let atom = self.cells.atlas.semantic.span_atom_id(span) as usize;
            let support = events
                .carrier_support(atom)
                .expect("a semantic boundary span has original support");
            let mut cuts = [None; 3];
            for (cut, plane) in cuts.iter_mut().zip([X, Y, Z]) {
                if let Some(first) = predicates.fixed_plane_cut(support, plane, false)? {
                    let last = predicates
                        .fixed_plane_cut(support, plane, true)?
                        .expect("the opposite branch of a nonzero cut");
                    *cut = Some(if predicates.compare_directions(first, last)?.is_gt() {
                        last
                    } else {
                        first
                    });
                }
            }
            let [a, b] = edge.map(|node| events.direction(node));
            let mut positive = None;
            for (u, v) in [(Y, Z), (Z, X), (X, Y)] {
                let sign =
                    predicates.cross_dot(a, b, Direction::Native(u), Direction::Native(v))?;
                if sign != ExactSign::Zero {
                    positive = Some(sign == ExactSign::Positive);
                    break;
                }
            }
            boundary.push(OriginalBoundaryKey {
                cuts,
                positive: positive.expect("a boundary edge has a nonzero normal"),
                ends: (run.ends[0] != run.ends[1])
                    .then(|| run.ends.map(|node| events.direction(node))),
            });
        }
        try_sort_by(&mut boundary, |a, b| compare_boundary(predicates, a, b))?;
        Ok(OriginalSelectionKey {
            full: boundary.is_empty() && self.full_witness(&selected),
            boundary,
        })
    }

    /// Compare keys from this operation without hiding predicate refusals in Ord.
    pub(in crate::geometry::topology::spherical) fn compare_keys(
        &self,
        first: &OriginalSelectionKey<'_>,
        last: &OriginalSelectionKey<'_>,
    ) -> Result<Ordering> {
        let order = first.full.cmp(&last.full);
        if order != Ordering::Equal {
            return Ok(order);
        }
        for (a, b) in first.boundary.iter().zip(&last.boundary) {
            let order = compare_boundary(self.cells.atlas.events().predicates(), a, b)?;
            if order != Ordering::Equal {
                return Ok(order);
            }
        }
        Ok(first.boundary.len().cmp(&last.boundary.len()))
    }
}

fn compare_boundary(
    predicates: &Predicates,
    first: &OriginalBoundaryKey<'_>,
    last: &OriginalBoundaryKey<'_>,
) -> Result<Ordering> {
    let kind = first.ends.is_some().cmp(&last.ends.is_some());
    if kind != Ordering::Equal {
        return Ok(kind);
    }
    for (a, b) in first.cuts.iter().zip(&last.cuts) {
        let order = match (a, b) {
            (Some(a), Some(b)) => predicates.compare_directions(*a, *b)?,
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
        };
        if order != Ordering::Equal {
            return Ok(order);
        }
    }
    let orientation = first.positive.cmp(&last.positive);
    if orientation != Ordering::Equal {
        return Ok(orientation);
    }
    if let (Some(a), Some(b)) = (first.ends, last.ends) {
        for (a, b) in a.into_iter().zip(b) {
            let order = predicates.compare_directions(a, b)?;
            if order != Ordering::Equal {
                return Ok(order);
            }
        }
    }
    Ok(Ordering::Equal)
}
