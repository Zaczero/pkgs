//! Literal coordinate-plane sources for the planar constrained mesh.
//!
//! Original occurrences retain their source ordinal and first XY record.
//! Geographic Chart regions use the canonical Q source and region consumer.

use super::*;

/// Select the first full source point at each XY key, then order those points
/// by XY for the exact mesh.
fn selected_source_sites(points: &[Point]) -> Result<Vec<Point>> {
    let mut selected = crate::collections::try_hash_map_with_capacity(points.len())?;
    for &point in points {
        selected.entry(PointKey::new(point)).or_insert(point);
    }
    let mut selected: Vec<_> = selected.into_values().collect();
    selected.sort_unstable_by(|left, right| {
        left.x
            .total_cmp(&right.x)
            .then_with(|| left.y.total_cmp(&right.y))
    });
    Ok(selected)
}

pub(super) struct ConstrainedSourcePlan {
    pub(super) vertices: Vec<Point>,
    pub(super) sources: Vec<cdt::SourceConstraint>,
    pub(super) source_rings: Vec<cdt::SourceRingStart>,
    pub(super) coordinates: cdt::CdtCoordinates,
}

#[expect(
    clippy::indexing_slicing,
    reason = "source endpoint keys come from the ring points collected above, and their site IDs index the selected vertex column used to build the map"
)]
pub(super) fn constrained_source_plan(
    rings: &[(RingOwner, &Ring)],
) -> Result<ConstrainedSourcePlan> {
    let capacity = rings.iter().try_fold(0_usize, |total, ring| {
        total
            .checked_add(ring.1.coords().coord_count())
            .ok_or(crate::error::ResourceError::SizeOverflow)
    })?;
    let mut source_points = Vec::with_capacity(capacity);
    for &(_, ring) in rings {
        for index in 0..ring.coords().coord_count() {
            source_points.push(ring.coords().nth_coord(index));
        }
    }
    let vertices = selected_source_sites(&source_points)?;
    let mut indices = crate::collections::try_hash_map_with_capacity(vertices.len())?;
    for (site, point) in vertices.iter().enumerate() {
        indices.insert(PointKey::new(*point), site);
    }
    let mut sources = Vec::with_capacity(capacity);
    let mut source_rings = Vec::with_capacity(rings.len());
    let mut seen = crate::collections::try_hash_set_with_capacity(capacity)?;
    let mut occurrence_start = 0_usize;
    let mut source_root_start = 0_usize;
    for &(owner, ring) in rings {
        let coords = ring.coords();
        source_rings.push(cdt::SourceRingStart::new(sources.len(), owner));
        for index in 0..coords.coord_count().saturating_sub(1) {
            let start = coords.nth_coord(index);
            let end_index = index
                .checked_add(1)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            let end = coords.nth_coord(end_index);
            if same_point(start.xy(), end.xy()) {
                continue;
            }
            let key = ordered_constraint_key(start.xy(), end.xy());
            if !seen.insert(key) {
                let previous = sources
                    .iter()
                    .find(|source: &&cdt::SourceConstraint| {
                        ordered_constraint_key(source.start.xy(), source.end.xy()) == key
                    })
                    .expect("a seen source edge has an admitted source constraint");
                let previous_owner = cdt::source_ring_owner(previous.id, &source_rings)
                    .expect("an admitted source constraint belongs to a source ring");
                return Err(overlapping_rings_error(previous_owner, owner));
            }
            let start_site = indices[&PointKey::new(start)];
            let end_site = indices[&PointKey::new(end)];
            let id = sources.len();
            let start_occurrence = occurrence_start
                .checked_add(index)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            let source_root = source_root_start
                .checked_add(index)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            let end_occurrence = start_occurrence
                .checked_add(1)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            sources.push(cdt::SourceConstraint {
                id,
                source_root,
                start: vertices[start_site],
                end: vertices[end_site],
                start_site,
                end_site,
                start_occurrence,
                end_occurrence,
            });
        }
        occurrence_start = occurrence_start
            .checked_add(coords.coord_count())
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        source_root_start = source_root_start
            .checked_add(coords.coord_count().saturating_sub(1))
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
    }
    drop((indices, seen));
    let coordinates = cdt::CdtCoordinates::raw(&vertices, &source_points);
    Ok(ConstrainedSourcePlan {
        vertices,
        sources,
        source_rings,
        coordinates,
    })
}

fn ordered_constraint_key(a: XY, b: XY) -> (PointKey, PointKey) {
    let (a, b) = (PointKey::new(a), PointKey::new(b));
    if a <= b { (a, b) } else { (b, a) }
}

/// Deduplicate exact endpoint keys and discard zero-length constraint segments.
#[cfg(test)]
pub(crate) fn cleanup_constraint_lines(lines: Vec<[XY; 2]>) -> Vec<[XY; 2]> {
    let mut prepared: Vec<[XY; 2]> = Vec::with_capacity(lines.len());
    let mut seen = std::collections::HashSet::with_capacity(lines.len());
    for [start, end] in lines {
        if !same_point(start, end) && seen.insert(ordered_constraint_key(start, end)) {
            prepared.push([start, end]);
        }
    }
    prepared
}
