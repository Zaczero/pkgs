//! Raw coverage facts borrowed from one original spherical construction.
//!
//! Original ring validity, source endpoint images and occupied row faces are
//! read before any derived contact subdivision. Both standalone coverage tools
//! and retained groups use this analysis without collecting or noding again.

use super::super::graph::SourceFragment;
use super::super::support::{Occurrences, SupportCells};
use super::super::validity::PolygonValidity;
use super::RowSupport;
use crate::geometry::Loc;
use crate::geometry::sources::SourcePathKind;

/// Original-row diagnostics share the same native span namespace.
#[derive(Default)]
pub(super) struct CoverageRowFacts {
    /// Offending source boundary spans, sorted in the native order.
    pub(super) invalid: Vec<usize>,
    /// Actual unmatched areal interfaces in that same order.
    pub(super) unmatched: Vec<usize>,
}

/// Source-only diagnostics; no coordinate map or field resolution participates.
pub(super) struct NativeCoverageFacts {
    /// Diagnostics in original input row order, including empty rows.
    pub(super) by_row: Vec<CoverageRowFacts>,
    /// Every row is valid in isolation, irrespective of inter-row diagnostics.
    pub(super) individually_valid: bool,
}

impl NativeCoverageFacts {
    /// Ordinary coverage validity, independent of an optional gap-width query.
    pub(super) fn is_valid(&self, rows: &RowSupport) -> bool {
        self.individually_valid
            && self.by_row.iter().all(|row| row.invalid.is_empty())
            && rows.faces.iter().all(|&root| rows.sets.count(root) <= 1)
    }

    /// Read a diagnostic row issued by the original source census.
    #[expect(
        clippy::indexing_slicing,
        reason = "the source issues the row IDs and determines this bank's length"
    )]
    pub(super) fn row(&self, row: usize) -> &CoverageRowFacts {
        &self.by_row[row]
    }

    /// Mutate a diagnostic row in the same census used to build the facts.
    #[expect(
        clippy::indexing_slicing,
        reason = "the source issues the row IDs and determines this bank's length"
    )]
    fn row_mut(&mut self, row: usize) -> &mut CoverageRowFacts {
        &mut self.by_row[row]
    }
}

/// Individual validity is computed for every original row before analysis.
#[expect(
    clippy::indexing_slicing,
    reason = "the validity result and row ID come from the same source census"
)]
fn source_row_is_valid(row_validity: &[PolygonValidity], row: usize) -> bool {
    row_validity[row].is_valid()
}

/// Analyze the same native cells and original-row support owned by the caller.
pub(super) fn analyze(
    cells: &SupportCells<'_, impl Occurrences>,
    rows: &RowSupport,
    row_validity: &[PolygonValidity],
) -> NativeCoverageFacts {
    let mut facts = NativeCoverageFacts {
        by_row: std::iter::repeat_with(CoverageRowFacts::default)
            .take(cells.sources.row_count)
            .collect(),
        individually_valid: row_validity.iter().copied().all(PolygonValidity::is_valid),
    };
    let mut interfaces = Vec::new();
    for (span, &atom_id) in cells.world.span_atoms().iter().enumerate() {
        interfaces.clear();
        let atom = cells.atoms.atom(atom_id as usize);
        for fragment in cells.atom_fragments(atom) {
            if let SourceFragment::Edge { source, .. } = fragment {
                let (_, path) = cells
                    .sources
                    .original_edge_path(source)
                    .expect("source edge");
                let SourcePathKind::Ring { polygon, .. } = path.kind else {
                    continue;
                };
                let row = cells.sources.polygon_row(polygon);
                let mut ends = cells.occurrences.edge_ends(source);
                ends.sort_unstable();
                interfaces.push((row, ends));
                if !source_row_is_valid(row_validity, row) {
                    facts.row_mut(row).invalid.push(span);
                }
            }
        }
        interfaces.sort_unstable();
        interfaces.dedup();
        let [left, right] = cells
            .world
            .directed_faces(span.wrapping_mul(2))
            .map(|face| face as usize);
        let overlap = [left, right]
            .into_iter()
            .any(|face| rows.sets.count(rows.face_root(face)) > 1);
        let minimum = interfaces.iter().min_by_key(|&&(_, ends)| ends).copied();
        let maximum = interfaces.iter().max_by_key(|&&(_, ends)| ends).copied();
        let minimum_other = minimum.and_then(|(first, _)| {
            interfaces
                .iter()
                .filter(|&&(row, _)| row != first)
                .min_by_key(|&&(_, ends)| ends)
                .copied()
        });
        let maximum_other = maximum.and_then(|(first, _)| {
            interfaces
                .iter()
                .filter(|&&(row, _)| row != first)
                .max_by_key(|&&(_, ends)| ends)
                .copied()
        });
        for &(row, ends) in &interfaces {
            if !matches!(rows.span(row, span), Loc::Boundary) {
                continue;
            }
            let row_facts = facts.row_mut(row);
            if !interfaces
                .iter()
                .any(|&(other, other_ends)| other != row && ends == other_ends)
            {
                row_facts.unmatched.push(span);
            }
            let mismatched = [
                minimum.filter(|&(other, _)| other != row).or(minimum_other),
                maximum.filter(|&(other, _)| other != row).or(maximum_other),
            ]
            .into_iter()
            .flatten()
            .any(|(other, other_ends)| other != row && ends != other_ends);
            if overlap || mismatched {
                row_facts.invalid.push(span);
            }
        }
    }
    for row in &mut facts.by_row {
        row.invalid.dedup();
        row.unmatched.dedup();
    }
    facts
}
