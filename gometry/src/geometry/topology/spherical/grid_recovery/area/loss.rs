//! Preselection preservation obligations when a routed shell loses area.
//!
//! A native retrace is not proof of unavoidable collapse. Only the shell
//! link visiting the foreign mandatory vertex is an editable candidate.

use super::super::LinkConflict;
use crate::error::Result;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::topology::spherical::graph::original::events::{EventOrigin, RoutedEventView};
pub(super) use crate::geometry::topology::spherical::support::area::{ShellLabels, shell_labels};
use crate::work::Work;

/// Candidate links that retrace across a distinct mandatory vertex of their
/// own simple, hole-free shell. Authority to repair requires a lost label.
pub(super) fn retraced_shell_links(
    sources: &SourceCatalog,
    drawing: RoutedEventView<'_>,
    work: &mut impl Work,
) -> Result<Vec<(usize, usize)>> {
    let drawn = drawing.graph();
    let mut result = Vec::new();
    for (index, (word, link)) in drawing.edge_words().enumerate() {
        work.charge_into_error(1)?;
        let interior = match word.visits() {
            [_, interior @ .., _] if !interior.is_empty() => interior,
            _ => continue,
        };
        let (_, path) = sources.admitted_edge_path(link.source);
        let SourcePathKind::Ring {
            polygon,
            hole: false,
            ..
        } = path.kind
        else {
            continue;
        };
        if sources.polygon_paths(polygon).len() != 1 {
            continue;
        }
        // An exactly equatorial source cannot leave equatorial drawn support.
        if path
            .edge_points(link.source)
            .iter()
            .chain(&link.points)
            .all(|p| p.y == 0.)
        {
            continue;
        }
        let mut attached = false;
        for &id in interior {
            work.charge_into_error(1)?;
            for origin in drawn.event_at_id(id).origins() {
                work.charge_into_error(1)?;
                if let EventOrigin::Endpoint { source, .. } = *origin
                    && source != index
                {
                    let other = drawing.link_at(source).source;
                    if path.edges.contains(&other) && other != link.source {
                        attached = true;
                    }
                }
            }
        }
        if attached {
            work.charge_into_error(1)?;
            result.push((polygon, index));
        }
    }
    Ok(result)
}

pub(super) fn lost_shell_conflicts(
    nominations: &[(usize, usize)],
    original: &ShellLabels,
    drawn: &ShellLabels,
    drawing: RoutedEventView<'_>,
    work: &mut impl Work,
) -> Result<Vec<LinkConflict>> {
    work.charge_product_into_error(nominations.len(), 1)?;
    Ok(nominations
        .iter()
        .filter_map(|&(member, link)| {
            // The original word bounded occupied area. A drawn word can lose
            // that transition on only part of its run, while its member still
            // owns other open faces. That is not a withdrawal.
            let lost_whole = !drawn.member_occupied(member);
            let lost_piece = drawn.word_silent(link);
            (original.member_occupied(member)
                && original.word_separates(drawing.link_at(link).source)
                && (lost_whole || lost_piece))
                .then_some(LinkConflict { link, site: None })
        })
        .collect())
}
