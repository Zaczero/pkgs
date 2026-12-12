//! Literal coordinate-plane sources for the planar constrained mesh.
//!
//! Original occurrences retain their source ordinal and first XY record.
//! Geographic Chart regions use the canonical Q source and region consumer.

use super::*;
use crate::geometry::Shape;

pub(super) struct ConstrainedSourcePlan {
    pub(super) vertices: Vec<Point>,
    pub(super) sources: Vec<cdt::SourceConstraint>,
    pub(super) source_rings: Vec<cdt::SourceRingStart>,
    pub(super) coordinates: cdt::CdtCoordinates,
}

/// Keep the first full point and (for indexed publication) its open-ring
/// ordinal at each XY. The exact coordinate certificate separately addresses
/// the closed sequence, including all duplicates and closure occurrences.
pub(super) fn constrained_source_plan(
    shape: &Shape,
    open_ordinals: Option<&mut Vec<usize>>,
) -> Result<Option<ConstrainedSourcePlan>> {
    let polygons = shape.mesh_polygons()?;
    if polygons.is_empty() {
        return Ok(None);
    }
    let rings = polygons
        .iter()
        .enumerate()
        .flat_map(|(polygon, value)| {
            value
                .rings()
                .enumerate()
                .map(move |(ring, value)| (RingOwner::new(polygon, ring), value))
        })
        .collect::<Vec<_>>();
    collect_source_sites(&rings, open_ordinals).map(Some)
}

#[expect(
    clippy::indexing_slicing,
    reason = "source endpoint keys come from the ring points collected above, and their site IDs index the selected vertex column used to build the map"
)]
pub(super) fn collect_source_sites(
    rings: &[(RingOwner, &Ring)],
    mut open_ordinals: Option<&mut Vec<usize>>,
) -> Result<ConstrainedSourcePlan> {
    let capacity = rings.iter().try_fold(0_usize, |total, ring| {
        total
            .checked_add(ring.1.coords().coord_count())
            .ok_or(crate::error::ResourceError::SizeOverflow)
    })?;
    let mut source_points = Vec::with_capacity(capacity);
    // A closure repeats the first XY; it consumes a certificate position but
    // cannot supply either a new site or a new open-ring ordinal.
    let open_count = capacity.wrapping_sub(rings.len());
    let mut vertices = Vec::with_capacity(open_count);
    let mut indices = crate::collections::try_hash_map_with_capacity(open_count)?;
    for (closures, &(_, ring)) in rings.iter().enumerate() {
        for point in ring {
            let ordinal = source_points.len().wrapping_sub(closures);
            indices.entry(PointKey::new(point)).or_insert_with(|| {
                vertices.push(point);
                ordinal
            });
            source_points.push(point);
        }
    }
    vertices.sort_unstable_by(|left, right| {
        left.x
            .total_cmp(&right.x)
            .then_with(|| left.y.total_cmp(&right.y))
    });
    // Reuse the same table for constraint endpoints: replace each first
    // occurrence by the site number in sorted mesh order.
    if let Some(ordinals) = &mut open_ordinals {
        ordinals.clear();
        ordinals.reserve(vertices.len());
    }
    for (site, &point) in vertices.iter().enumerate() {
        let ordinal = indices
            .get_mut(&PointKey::new(point))
            .expect("selected XY came from this map");
        if let Some(ordinals) = &mut open_ordinals {
            ordinals.push(*ordinal);
        }
        *ordinal = site;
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
