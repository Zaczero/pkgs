//! Boundary-proportional physical scores on the canonical spherical graph.
//!
//! Actual selected boundaries use their selected-side chart's regular polar
//! potential. Internal interfaces cancel. Only the south chart changes gauge:
//! its shared scaffold cycle supplies the longitude correction where both sides
//! are selected. That cycle is indexed once, then each region visits only its
//! own boundary contacts rather than every unrelated chart subdivision.

mod original;

use super::atoms::NativeAtoms;
use super::boundary::boundary_runs_with;
#[cfg(test)]
use super::boundary::{SelectionKey, boundary_runs};
use super::cells::SphericalCells;
use super::decomposition::ComputationalView;
use super::world::WorldCells;
use crate::error::Result;
use crate::geographic::GeodeticPole;
use crate::geometry::graph::forward_dart;
use crate::geometry::{ChartMetric, ExactDyadic, ExactRational};
use crate::work::Unmetered;

/// One operation's gauge-cut index, borrowed by all region scores.
pub(super) struct RegionScores<'a, G: ScoreGeometry = SphericalCells> {
    cells: &'a G,
    computation: ComputationalView<'a>,
    /// South-chart boundary departures, with the south chart on their left.
    cut: Vec<u32>,
    /// Position of each cut origin in `cut`, absent for other world sites.
    positions: Vec<Option<usize>>,
    /// Geometry-owned principal-branch site and integer lift at each cut origin.
    branch_sites: Vec<G::BranchSite>,
    turns: Vec<i64>,
    full_turn: i64,
}

/// Geometry authority behind one existing semantic/computational cell pair.
///
/// Continuation and branch lifts belong to that authority; rays are only
/// physical quadrature inputs. Refusals from original predicates propagate.
pub(super) trait ScoreGeometry {
    /// Minimal principal-branch state retained at one scaffold origin.
    type BranchSite;

    /// Borrow computational incidence and its semantic and chart side parents.
    fn computation(&self) -> ComputationalView<'_>;
    /// Semantic faces whose membership the scorer receives.
    fn semantic_world(&self) -> &WorldCells;
    /// Semantic span endpoints in that world's node namespace.
    fn semantic_atoms(&self) -> &NativeAtoms;
    /// Numerical unit ray for physical quadrature at a computational node.
    fn ray(&self, node: u32) -> Result<[f64; 3]>;
    /// Whether two directed computational edges share one forward great circle.
    fn continues(&self, a: u32, b: u32, c: u32) -> Result<bool>;
    /// Principal-branch state for a computational scaffold node.
    fn branch_site(&self, node: u32) -> Result<Self::BranchSite>;
    /// Integral lift of the principal longitude difference, with exact +/-pi
    /// differences left unwrapped. `angle` is zero while indexing the scaffold,
    /// and its physical principal angle when reconciling a selected interval.
    /// Original geometry determines the branch without that numerical angle.
    fn branch(&self, nodes: [u32; 2], sites: [&Self::BranchSite; 2], angle: f64) -> Result<i64>;
    /// Principal longitude change in radians, consistent with `branch`.
    fn angle(&self, a: u32, b: u32) -> Result<f64> {
        numerical_angle(self.ray(a)?, self.ray(b)?)
    }
}

impl ScoreGeometry for SphericalCells {
    type BranchSite = f64;

    fn computation(&self) -> ComputationalView<'_> {
        self.computation.view()
    }

    fn semantic_world(&self) -> &WorldCells {
        &self.world
    }

    fn semantic_atoms(&self) -> &NativeAtoms {
        &self.atoms
    }

    fn ray(&self, node: u32) -> Result<[f64; 3]> {
        Ok(computational_ray(self, node))
    }

    fn continues(&self, a: u32, b: u32, c: u32) -> Result<bool> {
        super::boundary::continues_great_circle(
            computational_ray(self, a),
            computational_ray(self, b),
            computational_ray(self, c),
        )
    }

    fn branch_site(&self, node: u32) -> Result<f64> {
        let [x, y, _] = computational_ray(self, node);
        Ok(y.atan2(x))
    }

    fn branch(&self, _nodes: [u32; 2], [first, last]: [&f64; 2], angle: f64) -> Result<i64> {
        Ok(branch_turn(last - first - angle))
    }
}

impl<'a> RegionScores<'a> {
    pub(super) fn new(cells: &'a SphericalCells) -> Self {
        Self::build(cells).expect("bounded dyadic score geometry")
    }

    /// Geometric tie key from a superset of this region's boundary spans.
    #[cfg(test)]
    pub(super) fn key(
        &self,
        spans: &[usize],
        selected: impl Fn(u32) -> bool,
    ) -> Result<SelectionKey> {
        let edges = self
            .selected_boundary(spans, &selected)
            .map(|(_, ends)| ends)
            .collect::<Vec<_>>();
        let ray = |node: u32| self.cells.graph.native.sites()[node as usize].ray;
        let mut boundary = boundary_runs(&edges, ray)?
            .iter()
            .map(|run| run.key(&edges, ray))
            .collect::<Result<Vec<_>>>()?;
        boundary.sort_unstable();
        Ok(SelectionKey {
            full: boundary.is_empty() && self.full_witness(&selected),
            boundary,
        })
    }
}

impl<'a, G: ScoreGeometry> RegionScores<'a, G> {
    fn build(cells: &'a G) -> Result<Self> {
        let computation = cells.computation();
        let (cut, positions) = south_scaffold(&computation);
        let branch_sites = cut
            .iter()
            .map(|&dart| {
                let [a, _] = computational_nodes(&computation, dart);
                cells.branch_site(a)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut turns = Vec::with_capacity(cut.len());
        let mut full_turn = 0_i64;
        let next = branch_sites.iter().skip(1).chain(branch_sites.first());
        for (&dart, sites) in cut.iter().zip(branch_sites.iter().zip(next)) {
            turns.push(full_turn);
            let nodes = computational_nodes(&computation, dart);
            full_turn = full_turn.wrapping_add(cells.branch(nodes, sites.into(), 0.0)?);
        }
        debug_assert_eq!(full_turn, -1, "south-left scaffold winds west once");
        Ok(Self {
            cells,
            computation,
            cut,
            positions,
            branch_sites,
            turns,
            full_turn,
        })
    }

    /// Selected-left semantic boundary with internal interfaces cancelled.
    fn selected_boundary<'b>(
        &'b self,
        spans: &'b [usize],
        selected: &'b impl Fn(u32) -> bool,
    ) -> impl Iterator<Item = (usize, [u32; 2])> + 'b {
        let world = self.cells.semantic_world();
        spans.iter().filter_map(move |&span| {
            let dart = forward_dart(span);
            let [left, right] = world.directed_faces(dart as usize).map(selected);
            (left != right).then(|| {
                (
                    span,
                    directed_nodes(self.cells.semantic_atoms(), world, dart | u32::from(!left)),
                )
            })
        })
    }

    /// Test any one face when no selected semantic boundary remains.
    fn full_witness(&self, selected: &impl Fn(u32) -> bool) -> bool {
        let seed = *self.cut.first().expect("south scaffold boundary");
        let [left, _] = self.computation.directed_parents(seed);
        selected(left)
    }

    /// Admitted south scaffold departure at a cyclic contact position.
    #[expect(
        clippy::indexing_slicing,
        reason = "contact positions were assigned by this scaffold's ordered boundary"
    )]
    fn cut_dart(&self, position: usize) -> u32 {
        self.cut[position]
    }

    /// Integral lift and principal-branch site at an admitted cut position.
    #[expect(
        clippy::indexing_slicing,
        reason = "branch site and lift columns are published in the same scaffold order"
    )]
    fn cut_branch(&self, position: usize) -> (i64, &G::BranchSite) {
        (self.turns[position], &self.branch_sites[position])
    }

    fn boundary<'b>(
        &'b self,
        spans: &'b [usize],
        selected: &'b impl Fn(u32) -> bool,
    ) -> impl Iterator<Item = (usize, [u32; 2])> + 'b {
        spans
            .iter()
            .flat_map(move |&span| self.computation.pieces(span).iter().copied())
            .filter_map(move |span| {
                let dart = forward_dart(span);
                let computation = &self.computation;
                let [left, right] = computation.directed_parents(dart).map(selected);
                if left == right {
                    return None;
                }
                let dart = dart.wrapping_add(u32::from(!left));
                let face = computation.world.dart_at(dart as usize).face;
                let chart = computation.chart(face);
                Some((chart, computational_nodes(computation, dart)))
            })
    }

    /// Integrate this selected support after cancelling internal interfaces.
    ///
    /// `spans` contains every boundary span once, but may contain internal spans.
    /// Scratch and integration work depend on that list and its cut contacts.
    /// A numerical zero never decides occupancy.
    pub(super) fn area(
        &self,
        spans: &[usize],
        selected: impl Fn(u32) -> bool,
        metric: &impl ChartMetric,
    ) -> Result<f64> {
        let mut edges: [Vec<[u32; 2]>; 6] = std::array::from_fn(|_| Vec::new());
        let mut contacts = Vec::new();
        #[expect(
            clippy::indexing_slicing,
            reason = "boundary node IDs and positions belong to the same computational world"
        )]
        let cut_position = |node: u32| self.positions[node as usize];
        for (chart, nodes) in self.boundary(spans, &selected) {
            #[expect(
                clippy::indexing_slicing,
                reason = "each computational parent is one of the six admitted cube charts"
            )]
            let chart_edges = &mut edges[chart];
            chart_edges.push(nodes);
            contacts.extend(nodes.into_iter().filter_map(cut_position));
        }
        let density = metric.chart_area_density(0.0, GeodeticPole::North);
        let mut total = ExactDyadic::zero();
        for (chart, edges) in edges.iter().enumerate() {
            let pole = if chart == self.computation.south {
                GeodeticPole::South
            } else {
                GeodeticPole::North
            };
            for run in boundary_runs_with(edges, |a, b, c| self.cells.continues(a, b, c))? {
                debug_assert_ne!(
                    run.ends[0], run.ends[1],
                    "a cube patch contains no whole great circle"
                );
                let [a, b] = run.ends;
                let [a, b] = [self.cells.ray(a)?, self.cells.ray(b)?];
                let value = crate::geometry::normal_arc_boundary_integral(
                    &density,
                    a,
                    b,
                    pole,
                    &mut Unmetered,
                )?;
                total = total.try_add(ExactDyadic::from_f64(value))?;
            }
        }
        contacts.sort_unstable();
        contacts.dedup();
        if contacts.is_empty() {
            contacts.push(0);
        }
        let states = contacts
            .iter()
            .map(|&position| {
                let [left, right] = self.computation.directed_parents(self.cut_dart(position));
                selected(left) && selected(right)
            })
            .collect::<Vec<_>>();
        let surface = metric.chart_surface_area();
        if states.iter().all(|&state| state) {
            total = total.try_add(ExactDyadic::from_f64(surface))?;
        } else if let Some(first_false) = states.iter().position(|&state| !state) {
            // Merge cyclic true intervals before numerical evaluation. A
            // tangency or unrelated scaffold subdivision creates no new term.
            let mut start = None;
            let pivot = first_false.wrapping_add(1);
            let (head, tail) = contacts.split_at(pivot);
            let (before, after) = states.split_at(pivot);
            for (&position, &occupied) in tail.iter().zip(after).chain(head.iter().zip(before)) {
                if occupied {
                    start.get_or_insert(position);
                } else if let Some(start) = start.take() {
                    let (angle, turns) = self.longitude_change(start, position)?;
                    total = total.try_subtract(ExactDyadic::from_f64(
                        surface / std::f64::consts::TAU * angle,
                    ))?;
                    total = total.try_subtract(
                        ExactDyadic::from_f64(surface)
                            .try_product(&ExactDyadic::from_i64(turns))?,
                    )?;
                }
            }
        }
        Ok(ExactRational::from_dyadic(total).round()?.max(0.0))
    }

    /// Stable small endpoint angle plus the cut's integral branch lift.
    fn longitude_change(&self, start: usize, end: usize) -> Result<(f64, i64)> {
        let [a, _] = computational_nodes(&self.computation, self.cut_dart(start));
        let [b, _] = computational_nodes(&self.computation, self.cut_dart(end));
        let angle = self.cells.angle(a, b)?;
        let [(start_turn, start_site), (end_turn, end_site)] =
            [start, end].map(|position| self.cut_branch(position));
        let turns = end_turn
            .wrapping_sub(start_turn)
            .wrapping_add(if end <= start { self.full_turn } else { 0 })
            .wrapping_sub(self.cells.branch([a, b], [start_site, end_site], angle)?);
        Ok((angle, turns))
    }
}

/// Ordered south-left chart boundary and its node-to-position index.
///
/// A complete cube atlas cuts a single simple chart boundary. Construction
/// assertions guard that invariant before the order is used for quadrature.
fn south_scaffold(computation: &ComputationalView<'_>) -> (Vec<u32>, Vec<Option<usize>>) {
    let south = computation.south;
    let mut outgoing = vec![None; computation.node_count];
    let mut seed = None;
    for (span, darts) in computation.world.span_darts().iter().enumerate() {
        let [left, right] = darts
            .each_ref()
            .map(|dart| computation.chart(dart.face) == south);
        if left == right {
            continue;
        }
        let dart = forward_dart(span) | u32::from(!left);
        let [a, _] = computational_nodes(computation, dart);
        #[expect(
            clippy::indexing_slicing,
            reason = "scaffold darts use endpoints in the admitted computational node domain"
        )]
        let outgoing_at = &mut outgoing[a as usize];
        assert!(
            outgoing_at.replace(dart).is_none(),
            "south scaffold has one departure per boundary site"
        );
        seed.get_or_insert(dart);
    }
    let seed = seed.expect("south chart has a scaffold boundary");
    let mut cut = Vec::new();
    let mut positions = vec![None; outgoing.len()];
    let mut dart = seed;
    loop {
        let [a, b] = computational_nodes(computation, dart);
        #[expect(
            clippy::indexing_slicing,
            reason = "scaffold origins are in the admitted computational node domain"
        )]
        let position = &mut positions[a as usize];
        assert!(
            position.replace(cut.len()).is_none(),
            "south scaffold closes only at its seed"
        );
        cut.push(dart);
        #[expect(
            clippy::indexing_slicing,
            reason = "the next endpoint is in the admitted computational node domain"
        )]
        let departure = outgoing[b as usize];
        dart = departure.expect("south scaffold boundary is closed");
        if dart == seed {
            break;
        }
    }
    (cut, positions)
}

fn branch_turn(delta: f64) -> i64 {
    if delta > std::f64::consts::PI {
        -1
    } else {
        i64::from(delta < -std::f64::consts::PI)
    }
}

fn directed_nodes(atoms: &NativeAtoms, world: &WorldCells, dart: u32) -> [u32; 2] {
    let mut nodes = world.span_nodes(atoms, (dart / 2) as usize);
    if dart % 2 != 0 {
        nodes.reverse();
    }
    nodes
}

fn computational_nodes(computation: &ComputationalView<'_>, dart: u32) -> [u32; 2] {
    directed_nodes(computation.atoms, computation.world, dart)
}

fn numerical_angle([ax, ay, _]: [f64; 3], [bx, by, _]: [f64; 3]) -> Result<f64> {
    let cross = ExactDyadic::from_f64(ax)
        .try_product(&ExactDyadic::from_f64(by))?
        .try_subtract(ExactDyadic::from_f64(ay).try_product(&ExactDyadic::from_f64(bx))?)?;
    let cross = ExactRational::from_dyadic(cross).round()?;
    Ok(cross.atan2(ax * bx + ay * by))
}

/// Numerical quadrature coordinates; exact computational geometry owns topology.
fn computational_ray(cells: &SphericalCells, node: u32) -> [f64; 3] {
    match &cells.computation.subdivision.cut_node(node).origin {
        super::decomposition::CutOrigin::Semantic(site) => {
            #[expect(
                clippy::indexing_slicing,
                reason = "semantic origins reference the native graph that issued its rays"
            )]
            let ray = cells.graph.native.rays()[*site as usize];
            ray.coordinates
        },
        super::decomposition::CutOrigin::Carrier { .. }
        | super::decomposition::CutOrigin::Corner => cells
            .computation
            .approximate_ray(node)
            .expect("bounded dyadic direction normalization"),
    }
}

#[cfg(test)]
impl SphericalCells {
    pub(super) fn selection_key(&self, faces: &[bool]) -> Result<SelectionKey> {
        RegionScores::new(self).key(
            &(0..self.world.span_atoms().len()).collect::<Vec<_>>(),
            |face| faces[face as usize],
        )
    }

    pub(super) fn selected_area(&self, faces: &[bool], metric: &impl ChartMetric) -> Result<f64> {
        RegionScores::new(self).area(
            &(0..self.world.span_atoms().len()).collect::<Vec<_>>(),
            |face| faces[face as usize],
            metric,
        )
    }
}
