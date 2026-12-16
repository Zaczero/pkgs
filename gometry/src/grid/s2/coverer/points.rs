//! Covers of isolated sites. UV identifies a small candidate
//! neighborhood; the published great-circle loops decide closed incidence.
use std::collections::BTreeSet;
use std::ops::ControlFlow;

use super::{CellId, CoverError, CoverRule, Coverer, Covering, ensure_cover_budget};
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::SphericalCenterFrame;
use crate::geographic::spherical_angles::predicates::{Direction, OriginalDirection, Predicates};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{MetricSupportRun, Point, RunIdentity, Shape};
use crate::grid::s2::cell::Cell;
use crate::grid::s2::projection::{Point3, valid_face_uv};

impl Coverer {
    /// Published loops at adjacent levels do not necessarily nest. Choose
    /// the finest affordable complete set, not just descendants of hits at
    /// some coarser level. Even a failed attempt allocates only to its cap.
    pub(super) fn cover_points(
        self,
        source: &Shape,
        frame: GeographicFrame,
        rule: CoverRule,
    ) -> Result<Covering, CoverError> {
        let target = self
            .max_cells
            .map_or(self.target_cells, |n| n.min(self.target_cells));
        for level in (self.min_level..=self.max_level)
            .step_by(usize::from(self.level_mod))
            .rev()
        {
            if level == self.min_level {
                break;
            }
            let attempt = Self {
                min_level: level,
                max_level: level,
                max_cells: Some(target),
                ..self
            };
            match attempt.fixed_points(source, frame, rule) {
                Err(CoverError::Budget(_)) => {},
                result => return result,
            }
        }
        self.fixed_points(source, frame, rule)
    }

    fn fixed_points(
        self,
        source: &Shape,
        frame: GeographicFrame,
        rule: CoverRule,
    ) -> Result<Covering, CoverError> {
        let mut ids = BTreeSet::new();
        if rule != CoverRule::Within {
            let centers = (rule == CoverRule::Center)
                .then(|| SphericalCenterFrame::new(frame))
                .transpose()?;
            let mut predicates = None;
            let mut emit = |id| -> Result<(), CoverError> {
                if let Err(error) = ensure_cover_budget(ids.len().saturating_add(1), self.max_cells)
                {
                    return if ids.contains(&id) {
                        Ok(())
                    } else {
                        Err(error.into())
                    };
                }
                ids.insert(id);
                Ok(())
            };
            let mut visit = |point: Point| -> Result<(), CoverError> {
                let ray = frame.spherical_direction(point)?;
                let [x, y, z] = ray;
                let xyz = Point3::new(x, y, z);
                let owner = CellId::from_point(xyz)
                    .parent(self.min_level)
                    .expect("valid level");
                if let Some(centers) = &centers {
                    // A center is separated from every grid line by at least
                    // half a leaf width, much more than codec displacement.
                    let center = centers.native_point(Cell::from_id(owner).center_lonlat())?;
                    if frame.same_spherical_site(point, center)? {
                        emit(owner)?;
                    }
                    return Ok(());
                }
                if proximity(owner, xyz) == Proximity::Inside {
                    return emit(owner);
                }
                // A displaced edge can switch ownership only to a cell
                // sharing an edge or a corner. Include diagonals even if
                // the intervening edge neighbor misses the point.
                let neighbors = owner.edge_neighbors();
                let predicates = exact(&mut predicates)?;
                let site = predicates.original(frame, point)?;
                let mut checked = Vec::with_capacity(4);
                for id in std::iter::once(owner)
                    .chain(neighbors)
                    .chain(neighbors.into_iter().flat_map(CellId::edge_neighbors))
                {
                    if proximity(id, xyz) == Proximity::Outside || checked.contains(&id) {
                        continue;
                    }
                    checked.push(id);
                    let corners = original_corners(predicates, Cell::from_id(id))?;
                    if covers(predicates, &corners, Direction::Original(&site))? {
                        emit(id)?;
                    }
                }
                Ok(())
            };
            if let ControlFlow::Break(error) =
                source.try_for_each_first_xy_point_run(|point| match visit(point) {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(e) => ControlFlow::Break(e),
                })
            {
                return Err(error);
            }
        }
        Ok(Covering {
            cells: ids.into_iter().map(|id| (id, false)).collect(),
            #[cfg(test)]
            stats: super::CoverStats::default(),
        })
    }
}

fn exact(predicates: &mut Option<Predicates>) -> crate::error::Result<&Predicates> {
    if predicates.is_none() {
        *predicates = Some(Predicates::new()?);
    }
    Ok(predicates.as_ref().expect("prepared point predicates"))
}

#[derive(PartialEq, Eq)]
enum Proximity {
    Inside,
    Outside,
    Boundary,
}
fn proximity(id: CellId, point: Point3) -> Proximity {
    let Some((u, v)) = valid_face_uv(id.face(), point) else {
        return Proximity::Outside;
    };
    let (a, b, c, d) = id.bound_uv();
    let margin = (u - a).min(b - u).min(v - c).min(d - v);
    if margin > Cell::UV_MARGIN {
        Proximity::Inside
    } else if margin < -Cell::UV_MARGIN {
        Proximity::Outside
    } else {
        Proximity::Boundary
    }
}

fn original_corners(
    predicates: &Predicates,
    cell: Cell,
) -> crate::error::Result<[OriginalDirection; 4]> {
    // A determinant can change sign just from rounding the three angular
    // directions to unit vectors. Keep all three source expressions.
    let [a, b, c, d] = cell
        .vertices_lonlat()
        .map(|p| predicates.original(GeographicFrame::crs84(), p));
    Ok([a?, b?, c?, d?])
}

fn covers(
    predicates: &Predicates,
    [a, b, c, d]: &[OriginalDirection; 4],
    site: Direction<'_>,
) -> crate::error::Result<bool> {
    for [left, right] in [[a, b], [b, c], [c, d], [d, a]] {
        if predicates.orientation(Direction::Original(left), Direction::Original(right), site)?
            == ExactSign::Negative
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Try one source vertex as a contact witness. The degree rectangle only
/// nominates a site: a miss leaves the joint relation to decide. Never run
/// a point-in-region query per vertex of a complex or unselected ring.
pub(super) fn vertex_witness(source: &Shape, cell: Cell) -> crate::error::Result<Option<Point>> {
    let bounds = cell.rect_bound(&cell.vertices_lonlat());
    let ControlFlow::Break(point) = source.try_for_each_first_xy_point_run(|point| {
        let longitude = if bounds.lng_lo <= bounds.lng_hi {
            bounds.lng_lo <= point.x && point.x <= bounds.lng_hi
        } else {
            bounds.lng_lo <= point.x || point.x <= bounds.lng_hi
        };
        if longitude && bounds.lat_lo <= point.y && point.y <= bounds.lat_hi {
            ControlFlow::Break(point)
        } else {
            ControlFlow::Continue(())
        }
    }) else {
        return Ok(None);
    };
    let predicates = Predicates::new()?;
    let corners = original_corners(&predicates, cell)?;
    let site = predicates.original(GeographicFrame::crs84(), point)?;
    Ok(covers(&predicates, &corners, Direction::Original(&site))?.then_some(point))
}

/// Original directions retained only for an ambiguous cell. A single input
/// edge can coincide with many cell edges (e.g. along the antimeridian).
pub(super) struct SourceArcs {
    predicates: Predicates,
    sites: Vec<OriginalDirection>,
    chains: Vec<Vec<OriginalDirection>>,
}

impl SourceArcs {
    pub(super) fn new(source: &Shape, frame: GeographicFrame) -> crate::error::Result<Self> {
        let mut arcs = Self {
            predicates: Predicates::new()?,
            sites: Vec::new(),
            chains: Vec::new(),
        };
        let mut append = |run: MetricSupportRun<'_>| -> crate::error::Result<()> {
            match run {
                MetricSupportRun::Point(p) => arcs.sites.push(arcs.predicates.original(frame, p)?),
                MetricSupportRun::MultiPoint(points) => {
                    for p in points {
                        arcs.sites.push(arcs.predicates.original(frame, p)?);
                    }
                },
                MetricSupportRun::SegmentChain(coords) => {
                    // A ring's stored CoordSeq includes the repeated closing
                    // site, so array_windows below also visits the final edge.
                    let chain = coords
                        .points()
                        .map(|p| arcs.predicates.original(frame, p))
                        .collect::<crate::error::Result<Vec<_>>>()?;
                    arcs.chains.push(chain);
                },
            }
            Ok(())
        };
        if let ControlFlow::Break(error) =
            source.for_each_first_support_run(RunIdentity::XY, |run| match append(run) {
                Ok(()) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            })
        {
            return Err(error);
        }
        Ok(arcs)
    }

    /// An admitted minor arc consists of positive combinations of its
    /// endpoints. If both endpoints lie on or outside the same supporting
    /// plane, no point of the arc can enter the open cell. Check every ring,
    /// including holes and even edges not contributing to the selected union.
    pub(super) fn avoids_open_cell(&self, cell: Cell) -> crate::error::Result<bool> {
        let corners = original_corners(&self.predicates, cell)?;
        let [a, b, c, d] = corners.each_ref().map(Direction::Original);
        for chain in &self.chains {
            'span: for [start, end] in chain.array_windows() {
                for [left, right] in [[a, b], [b, c], [c, d], [d, a]] {
                    if self
                        .predicates
                        .orientation(left, right, Direction::Original(start))?
                        != ExactSign::Positive
                        && self
                            .predicates
                            .orientation(left, right, Direction::Original(end))?
                            != ExactSign::Positive
                    {
                        continue 'span;
                    }
                }
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// A point or curve union meets a closed convex cell at a source site,
    /// a cell corner on a span, or a proper crossing. Retain the two angular
    /// frames separately: converting a grad vertex to degrees can move it.
    pub(super) fn meets_linework(&self, cell: Cell) -> crate::error::Result<bool> {
        let predicates = &self.predicates;
        let corners = original_corners(predicates, cell)?;
        for site in self.sites.iter().chain(self.chains.iter().flatten()) {
            if covers(predicates, &corners, Direction::Original(site))? {
                return Ok(true);
            }
        }
        let [a, b, c, d] = corners.each_ref().map(Direction::Original);
        for chain in &self.chains {
            for [start, end] in chain.array_windows() {
                let (first, last) = (Direction::Original(start), Direction::Original(end));
                for [left, right] in [[a, b], [b, c], [c, d], [d, a]] {
                    if predicates.on_minor_arc(first, last, left)?
                        || predicates.proper_crossing(first, last, left, right)? != 0
                    {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }
}
