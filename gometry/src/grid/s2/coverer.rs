//! S2 cover traversal. A forced descent can prune or emit a subtree only
//! with a certificate for every descendant, not the rounded parent polygon.
//! Spherical geometry and isolated sites test published cell loops directly
//! at admissible levels. Chart and Planar curves use conservative latitude/
//! longitude windows: disjoint windows prune; complete containment proves
//! interior. All three classifiers share the same visible-result budget.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use crate::geometry::Shape;
pub(crate) use crate::grid::coverer::CellClass;
use crate::grid::s2::cellid::{CellId, Face};
use crate::grid::s2::projection::MAX_LEVEL;
#[cfg(test)]
use crate::grid::source_query::GridSourceOwner;
use crate::grid::source_query::GridSourceQuery;
use crate::grid::{CoverBudgetExceeded, CoverError, ensure_cover_budget};

fn cover_total(counts: &[usize]) -> usize {
    counts.iter().fold(0_usize, |total, &count| {
        total
            .checked_add(count)
            .expect("simultaneous S2 frontier lengths fit usize")
    })
}

#[cfg(test)]
const S2_LEVEL_COUNT: usize = MAX_LEVEL as usize + 1;
mod candidate;
mod classify;
mod points;
mod rectangle;
mod refine;
mod stats;

use candidate::{
    Candidate, CandidateCertificate, Productivity, admit_visible_candidate, debug_assert_budget,
    is_visible, productive_state, retain_productive,
};
use classify::{CellClassifier, CoverContext, SphericalContext, classify_one, stage_children_at};
pub(crate) use stats::CoverStats;

/// Level budget for a covering. `min_level <= max_level`; emitted levels
/// satisfy `(level - min_level) % level_mod == 0`; `target_cells` guides
/// optional adaptive refinement. `max_cells` is a coarsening ceiling and hard
/// emission/allocation budget (`None` = unlimited); if the ceiling cannot be
/// met without violating `min_level`, construction returns a typed rejection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Coverer {
    pub min_level: u8,
    pub max_level: u8,
    pub level_mod: u8,
    /// Coarsening ceiling and finite emission/allocation cap; adaptive covering
    /// may return a typed rejection when it cannot meet this above `min_level`.
    /// `None` = unlimited.
    pub max_cells: Option<usize>,
    /// Adaptive refinement target, independent of the hard emission cap.
    pub target_cells: usize,
}

/// Public cell-selection rule applied while the cover tree emits results.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoverRule {
    Overlap,
    Within,
    Center,
}

/// An exact classified covering: one sorted cell column plus an interior bit.
#[derive(Clone, Debug)]
pub(crate) struct Covering {
    cells: Vec<(CellId, bool)>,
    #[cfg(test)]
    stats: CoverStats,
}

impl Covering {
    pub(crate) fn into_cells(self) -> Vec<(CellId, bool)> {
        self.cells
    }

    /// Test oracle view of every emitted cell.  Production callers consume
    /// the tagged column directly, so keeping this support accessor test-only
    /// avoids reviving a second aggregate API.
    #[cfg(test)]
    pub(crate) fn outer(&self) -> Vec<CellId> {
        self.cells.iter().map(|(id, _)| *id).collect()
    }

    #[cfg(test)]
    fn interior(&self) -> Vec<CellId> {
        self.cells
            .iter()
            .filter_map(|(id, interior)| interior.then_some(*id))
            .collect()
    }

    #[cfg(test)]
    const fn stats(&self) -> CoverStats {
        self.stats
    }
}

impl Coverer {
    /// `max_cells` is a coarsening ceiling for adaptive construction and a hard
    /// emission/allocation cap for fixed-level construction. If adaptive
    /// coarsening cannot meet it above `min_level`, return a typed rejection.
    /// `target_cells` remains the adaptive quality target and does not replace
    /// or widen this ceiling.
    const fn hard_budget(self) -> Option<usize> {
        self.max_cells
    }

    /// Adaptive refinement target.
    const fn target_budget(self) -> usize {
        self.target_cells
    }

    /// Cover one admitted Planar or Chart source through its selected query.
    ///
    /// Forced descent to `min_level` is **budget-aware and depth-first**.
    /// Fixed-level `max_cells` charges only cells visible under `rule`
    /// (emitted terminals and visible phase-2 queue entries),
    /// never the transient fail-open DFS frontier — conservative Boundary
    /// candidates can vanish on deeper classification, so the frontier size
    /// is not a lower bound on final emissions. Interior subtrees preflight
    /// exact `4^Δ` multiplicity before enumerating. Adaptive splits above
    /// `min_level` stage actual 4/16/64 (`level_mod`) non-Outside children and
    /// commit only when the projected total still fits `target_cells`;
    /// otherwise the parent is retained only when it is visible under `rule`
    /// (optional coarsening, never below `min_level`).
    ///
    /// `max_cells = None` is unlimited (factory `max_cells=None`).
    pub(crate) fn cover_selected(
        &self,
        source: &Shape,
        mut query: GridSourceQuery<'_>,
        rule: CoverRule,
    ) -> Result<Covering, CoverError> {
        if rule == CoverRule::Within && !query.has_area() {
            return Ok(Covering {
                cells: Vec::new(),
                #[cfg(test)]
                stats: CoverStats::default(),
            });
        }
        if let Some(points) = classify::selected_points(source, &mut query)? {
            return self.cover_spherical(
                &points,
                crate::geographic::GeographicFrame::crs84(),
                rule,
            );
        }
        let mut ctx = CoverContext { query };
        self.cover_prepared(&mut ctx, rule)
    }

    /// Cover canonical normal curves and selected spherical support.
    ///
    /// The admitted source owner stays outside the classifier for the complete
    /// traversal, so native queries can borrow its rays without self-reference.
    pub(crate) fn cover_spherical(
        &self,
        source: &Shape,
        frame: crate::geographic::GeographicFrame,
        rule: CoverRule,
    ) -> Result<Covering, CoverError> {
        if source.point_set_only() {
            return self.cover_points(source, frame, rule);
        }
        let complex = crate::geometry::SelectedSphericalComplex::build(source, frame)?;
        if source.topological_dimension() == crate::geometry::Dimension::Curve
            && !classify::has_segments(source)
        {
            return self.cover_points(source, frame, rule);
        }
        if rule == CoverRule::Within
            && !(0..complex.face_count()).any(|face| complex.face_selected(face as u32))
        {
            return Ok(Covering {
                cells: Vec::new(),
                #[cfg(test)]
                stats: CoverStats::default(),
            });
        }
        let mut ctx = SphericalContext::new(source, &complex, frame, self.min_level, rule)?;
        if rule != CoverRule::Overlap || self.min_level == self.max_level {
            return self.cover_prepared(&mut ctx, rule);
        }

        // A hit can move across an ID boundary when a great circle is
        // replaced by shorter arcs with newly rounded endpoints. Refine the
        // whole boundary together; a partial split can lose a component even
        // if every emitted cell is a real hit. Keep the last complete pass
        // on overflow. In particular never chase an invisible near-miss to
        // level 30 without first fitting each intervening visible frontier.
        let mut pass = Self {
            max_level: self.min_level,
            target_cells: usize::MAX,
            ..*self
        };
        let limit = self
            .max_cells
            .map_or(self.target_cells, |n| n.min(self.target_cells));
        drop(ctx.begin_step(self.min_level, limit));
        let mut result = pass.cover_prepared(&mut ctx, rule)?;
        pass.max_cells = Some(limit);
        while let Some(level) = self.refinement_target(pass.max_level) {
            if result.cells.len() > limit || result.cells.iter().all(|(_, interior)| *interior) {
                break;
            }
            pass.max_level = level;
            let next = match ctx.begin_step(level, limit) {
                Some(mut parents) => pass.refine_boundary(&mut ctx, &result, &mut parents),
                None => pass.cover_prepared(&mut ctx, rule),
            };
            match next {
                Err(CoverError::Budget(_)) => break,
                next => result = next?,
            }
        }
        Ok(result)
    }

    /// Only enclosure-Boundary cells can contribute new descendants. A
    /// published Interior that was not certified by its enclosure is also
    /// in `parents`: replace it, never emit it alongside a descendant.
    fn refine_boundary(
        self,
        ctx: &mut SphericalContext<'_>,
        previous: &Covering,
        parents: &mut [CellId],
    ) -> Result<Covering, CoverError> {
        parents.sort_unstable();
        let mut cells = Vec::new();
        for &(id, interior) in &previous.cells {
            if interior && parents.binary_search(&id).is_err() {
                cells.push((id, true));
            }
        }
        let mut stats = CoverStats::default();
        let mut staged = Vec::new();
        for &parent in parents.iter() {
            stage_children_at(ctx, parent, self.max_level, None, &mut staged, &mut stats)?;
            for candidate in &staged {
                let CandidateCertificate { id, class, .. } = candidate.certificate;
                if class != CellClass::Outside {
                    ensure_cover_budget(cells.len().saturating_add(1), self.hard_budget())?;
                    cells.push((id, class == CellClass::Interior));
                }
            }
        }
        cells.sort_unstable_by_key(|(id, _)| *id);
        Ok(Covering {
            cells,
            #[cfg(test)]
            stats,
        })
    }

    fn cover_prepared(
        &self,
        ctx: &mut impl CellClassifier,
        rule: CoverRule,
    ) -> Result<Covering, CoverError> {
        let mut stats = CoverStats::default();
        // E = emitted cells; Q = visible phase-2 emissions. Non-visible
        // candidates use depth-first scratch and never consume max_cells.
        let mut cells: Vec<(CellId, bool)> = Vec::with_capacity(1);
        let fixed_depth = self.min_level == self.max_level;
        // Visible phase-2 frontier (candidates already at/above min_level).
        let mut queue: BinaryHeap<(Reverse<u8>, CellId, Candidate)> = if fixed_depth {
            BinaryHeap::new()
        } else {
            BinaryHeap::with_capacity(6)
        };
        // Non-visible boundary candidates can still have visible descendants.
        // Keep them depth-first so scratch scales with depth/fanout, not the
        // number of discarded candidates.
        let stack_depth_capacity = usize::from(MAX_LEVEL)
            .checked_mul(3)
            .expect("S2 stack depth capacity fits usize");
        let mut invisible: Vec<Candidate> = if fixed_depth {
            Vec::new()
        } else {
            Vec::with_capacity(stack_depth_capacity)
        };
        // Phase-1 DFS stack: unresolved candidates still below min_level.
        // Fail-open Boundary entries may later classify Outside — do not
        // charge them until proven productive.
        let dfs_capacity = Face::ALL
            .len()
            .checked_add(stack_depth_capacity)
            .expect("S2 DFS capacity fits usize");
        let mut dfs: Vec<Candidate> = Vec::with_capacity(dfs_capacity);
        // Reusable staging buffer for 4/16/64 target descendants.
        let mut staged: Vec<Candidate> = Vec::with_capacity(64);

        self.seed_faces(
            ctx,
            rule,
            &mut cells,
            &mut dfs,
            &mut queue,
            &mut invisible,
            &mut stats,
        )?;
        self.drain_invisible(
            ctx,
            rule,
            &mut cells,
            &mut queue,
            &mut invisible,
            &mut staged,
            &mut stats,
        )?;
        self.force_min_level(
            ctx,
            rule,
            &mut cells,
            &mut dfs,
            &mut queue,
            &mut invisible,
            &mut staged,
            &mut stats,
        )?;
        self.adaptive_emit(
            ctx,
            rule,
            &mut cells,
            &mut queue,
            &mut invisible,
            &mut staged,
            &mut stats,
        )?;

        cells.sort_unstable_by_key(|(id, _)| *id);
        Ok(Covering {
            cells,
            #[cfg(test)]
            stats,
        })
    }

    #[cfg(test)]
    fn cover_identity(&self, source: &Shape) -> Result<Covering, CoverError> {
        self.cover_identity_for_rule(source, CoverRule::Overlap)
    }

    #[cfg(test)]
    fn cover_identity_for_rule(
        &self,
        source: &Shape,
        rule: CoverRule,
    ) -> Result<Covering, CoverError> {
        let domain =
            crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
        let owner = GridSourceOwner::build(source, domain)?;
        let query = owner.query()?;
        self.cover_selected(source, query, rule)
    }
}

#[cfg(test)]
#[path = "coverer/tests.rs"]
mod tests;
