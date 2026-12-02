//! Coverage source-edge diagnostics on canonical Q incidence and known rows.
//!
//! The occupancy sweep retains known-row locations even when another row rejects.
//! Individual issues exclude those rows from inter-row comparisons; their genuine
//! original edges remain diagnostic. Native encoding is a later publication step.

use super::{ExactGeographicTopology, SourceRowId};
use crate::error::Result;
use crate::geometry::{GeometryErrorKind, Loc, ValidationIssue};
use crate::work::Work;

struct NodeEdge {
    row: usize,
    edge: usize,
    interior: bool,
}

impl ExactGeographicTopology {
    /// Complete boundary-row sets among individually valid, source-admitted rows.
    #[expect(
        clippy::indexing_slicing,
        reason = "canonical source IDs and row queries share this topology's admitted inventory"
    )]
    pub(in crate::geometry::topology) fn coverage_span_boundary_rows(
        &self,
        issues: &[Option<ValidationIssue>],
        work: &mut impl Work,
    ) -> Result<Vec<Vec<usize>>> {
        if issues.len() != self.sources.row_count {
            return Err(GeometryErrorKind::message(
                "coverage issues do not match original rows",
            ));
        }
        let rows = issues
            .iter()
            .enumerate()
            .map(|(row, issue)| {
                if issue.is_some() {
                    return Ok(None);
                }
                self.known_row_locations(SourceRowId(u32::try_from(row).expect("admitted row")))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut result = Vec::with_capacity(self.q.spans.len());
        let mut boundary = Vec::new();
        for (span_index, span) in self.q.spans.iter().enumerate() {
            work.charge_into_error(1)?;
            boundary.clear();
            for owner in &span.owners {
                let source = self.sources.active_edge(owner.source_edge);
                let row = source.row.0 as usize;
                if let Some(query) = &rows[row]
                    && query.span(span_index)? == Some(Loc::Boundary)
                {
                    boundary.push(row);
                }
            }
            boundary.sort_unstable();
            boundary.dedup();
            result.push(boundary.clone());
        }
        Ok(result)
    }

    /// `issues` is this owner's original-row verdict column, not a geometry mask.
    #[expect(
        clippy::indexing_slicing,
        reason = "canonical source, node, span and face IDs index columns sized from this same topology"
    )]
    pub(in crate::geometry::topology) fn coverage_invalid_source_edges(
        &self,
        issues: &[Option<ValidationIssue>],
        work: &mut impl Work,
    ) -> Result<Vec<bool>> {
        if issues.len() != self.sources.row_count {
            return Err(GeometryErrorKind::message(
                "coverage issues do not match original rows",
            ));
        }
        let mut invalid = self
            .sources
            .edges
            .iter()
            .map(|edge| issues[edge.row.0 as usize].is_some())
            .collect::<Vec<_>>();
        let rows = issues
            .iter()
            .enumerate()
            .map(|(row, issue)| {
                if issue.is_some() {
                    return Ok(None);
                }
                self.known_row_locations(SourceRowId(u32::try_from(row).expect("admitted row")))
            })
            .collect::<Result<Vec<_>>>()?;
        let q = &self.q;
        let mut span_rows = vec![Vec::new(); q.spans.len()];
        let mut span_edges = vec![Vec::new(); q.spans.len()];
        let mut shared = vec![false; q.spans.len()];
        let mut face_spans = vec![Vec::new(); q.global_face_count];
        let mut incident = vec![Vec::new(); q.nodes.len()];
        let mut events: Vec<Vec<NodeEdge>> = std::iter::repeat_with(Vec::new)
            .take(q.nodes.len())
            .collect();
        for (span_index, span) in q.spans.iter().enumerate() {
            work.charge_into_error(1)?;
            if q.span_is_collapsed_pole(span_index)? {
                continue;
            }
            let edges = &mut span_edges[span_index];
            for owner in &span.owners {
                let edge = owner.source_edge.0 as usize;
                let row = self.sources.edges[edge].row.0 as usize;
                if let Some(query) = &rows[row]
                    && query.span(span_index)? == Some(Loc::Boundary)
                {
                    edges.push(edge);
                }
            }
            edges.sort_unstable();
            edges.dedup();
            if edges.is_empty() {
                continue;
            }
            for (endpoint, node) in span.nodes.into_iter().enumerate() {
                if endpoint == 0 || node != span.nodes[0] {
                    incident[node.0 as usize].push(span_index);
                }
            }
            let sources = &mut span_rows[span_index];
            for &edge in edges.iter() {
                work.charge_into_error(1)?;
                let source = &self.sources.edges[edge];
                let row = source.row.0 as usize;
                sources.push(row);
                let endpoints = q.source_edge_ports[edge].map(|port| q.port(port).node);
                for node in span.nodes {
                    let at = &mut events[node.0 as usize];
                    if !at.iter().any(|event| event.edge == edge) {
                        at.push(NodeEdge {
                            row,
                            edge,
                            interior: !endpoints.contains(&node),
                        });
                    }
                }
            }
            sources.sort_unstable();
            sources.dedup();
            if let Some([left, right]) = q.span_global_faces[span_index] {
                face_spans[left.0 as usize].push(span_index);
                if left != right {
                    face_spans[right.0 as usize].push(span_index);
                }
                if let &[first, second] = sources.as_slice() {
                    let first = rows[first].as_ref().expect("known source row");
                    let second = rows[second].as_ref().expect("known source row");
                    shared[span_index] = first.span(span_index)? == Some(Loc::Boundary)
                        && second.span(span_index)? == Some(Loc::Boundary)
                        && first.face(left) != second.face(left);
                }
            }
        }
        if span_edges.iter().all(Vec::is_empty) {
            return Ok(invalid);
        }
        // Enumerate the existing sparse face occupancy once. In particular,
        // Full rows still nominate every other row's offending boundary.
        q.support
            .known_locations()
            .face_rows
            .for_each_face_occupants(work, |face, occupants, work| {
                for &span in &face_spans[face.0 as usize] {
                    for other in occupants {
                        let other = other.0 as usize;
                        if rows[other].is_none() {
                            continue;
                        }
                        for &source in &span_rows[span] {
                            work.charge_into_error(1)?;
                            if source != other
                                && !(shared[span] && span_rows[span].binary_search(&other).is_ok())
                            {
                                for &edge in &span_edges[span] {
                                    if self.sources.edges[edge].row.0 as usize == source {
                                        invalid[edge] = true;
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            })?;
        for (node, at) in events.iter().enumerate() {
            work.charge_into_error(1)?;
            for (index, left) in at.iter().enumerate() {
                for right in at.iter().skip(index.wrapping_add(1)) {
                    work.charge_into_error(1)?;
                    if left.row == right.row || !(left.interior || right.interior) {
                        continue;
                    }
                    // Joint noding cannot supply the other row's missing
                    // original vertex. Only a contact interior to both source
                    // edges can be a common derived subdivision.
                    if left.interior != right.interior {
                        invalid[left.edge] = true;
                        invalid[right.edge] = true;
                        continue;
                    }
                    let mut common = 0_usize;
                    for &span in &incident[node] {
                        work.charge_into_error(1)?;
                        if span_rows[span].binary_search(&left.row).is_ok()
                            && span_rows[span].binary_search(&right.row).is_ok()
                        {
                            common = common.wrapping_add(1);
                            if common >= 2 {
                                break;
                            }
                        }
                    }
                    if common < 2 {
                        invalid[left.edge] = true;
                        invalid[right.edge] = true;
                    }
                }
            }
        }
        Ok(invalid)
    }
}
