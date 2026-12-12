use super::{
    Coordinates, EarcutCornerId, Orientation, Point, Result, RingWinding, open_point_cycle_winding,
    orientation, point_on_segment, same_point, validate_earcut_ring,
};
#[cfg(test)]
use crate::geometry::dedup_consecutive_points;

#[cfg(test)]
pub(crate) fn cleaned_earcut_ring<C: Coordinates + ?Sized>(
    ring: &C,
    exterior_cw: bool,
) -> Result<Vec<Point>> {
    let mut next_occurrence = 0_usize;
    cleaned_earcut_ring_with_ids(ring, exterior_cw, 0, &mut next_occurrence)
        .map(|(points, _)| points)
}

pub(super) fn cleaned_earcut_ring_with_ids<C: Coordinates + ?Sized>(
    ring: &C,
    exterior_cw: bool,
    source_ring: usize,
    next_occurrence: &mut usize,
) -> Result<(Vec<Point>, Vec<EarcutCornerId>)> {
    let mut vertices = open_ring(ring);
    let mut identities = source_identities(source_ring, vertices.len(), next_occurrence)?;
    dedup_circular_points_with_ids(&mut vertices, &mut identities);
    strip_collinear_vertices_with_ids(&mut vertices, Some(&mut identities));
    orient_earcut_ring_with_ids(&mut vertices, Some(&mut identities), exterior_cw);
    validate_earcut_ring(&vertices)?;
    Ok((vertices, identities))
}

#[cfg(test)]
pub(crate) fn orient_earcut_ring(vertices: &mut [Point], exterior_cw: bool) {
    orient_earcut_ring_with_ids(vertices, None, exterior_cw);
}

fn orient_earcut_ring_with_ids(
    vertices: &mut [Point],
    identities: Option<&mut Vec<EarcutCornerId>>,
    exterior_cw: bool,
) {
    if let Some(identities) = identities.as_deref() {
        debug_assert_eq!(vertices.len(), identities.len());
    }
    if vertices.len() < 3 {
        return;
    }
    let is_clockwise = open_point_cycle_winding(vertices) == RingWinding::Clockwise;
    if is_clockwise != exterior_cw {
        vertices.reverse();
        if let Some(identities) = identities {
            identities.reverse();
        }
    }
}

fn dedup_circular_points_with_ids(vertices: &mut Vec<Point>, identities: &mut Vec<EarcutCornerId>) {
    debug_assert_eq!(vertices.len(), identities.len());
    let mut write = 0_usize;
    for read in 0..vertices.len() {
        let read_vertex = *vertices
            .get(read)
            .expect("the read cursor comes from the vertex length");
        if write != 0
            && vertices
                .get(write.wrapping_sub(1))
                .is_some_and(|&previous| same_point(previous, read_vertex))
        {
            continue;
        }
        let identity = identities
            .get(read)
            .copied()
            .expect("source identities stay parallel with the vertices");
        *vertices
            .get_mut(write)
            .expect("the write cursor never advances past the read cursor") = read_vertex;
        *identities
            .get_mut(write)
            .expect("source identities stay parallel with the vertices") = identity;
        write = write.wrapping_add(1);
    }
    vertices.truncate(write);
    identities.truncate(write);
    while vertices.len() > 1
        && same_point(
            *vertices.first().expect("checked non-empty"),
            *vertices.last().expect("checked non-empty"),
        )
    {
        vertices.pop();
        identities.pop();
    }
}

#[cfg(test)]
pub(crate) fn strip_collinear_vertices(vertices: &mut Vec<Point>) {
    strip_collinear_vertices_with_ids(vertices, None);
}

fn strip_collinear_vertices_with_ids(
    vertices: &mut Vec<Point>,
    mut identities: Option<&mut Vec<EarcutCornerId>>,
) {
    if vertices.len() < 3 {
        return;
    }
    if let Some(identities) = identities.as_deref() {
        debug_assert_eq!(vertices.len(), identities.len());
    }
    let is_collinear = |a: Point, b: Point, c: Point| -> bool {
        orientation(a, b, c) == Orientation::Collinear && point_on_segment(b, a, c)
    };
    // The accepted prefix is a stack. Pop while the incoming corner
    // extends a straight run, then write it once, along with its source
    // identity. The write head never passes unread input.
    let mut kept = 0_usize;
    for read in 0..vertices.len() {
        let (&point, prefix) = vertices
            .get(..=read)
            .and_then(<[_]>::split_last)
            .expect("the read cursor comes from the vertex length");
        while let Some([.., a, b]) = prefix.get(..kept)
            && is_collinear(*a, *b, point)
        {
            kept = kept.wrapping_sub(1);
        }
        if kept != read {
            vertices.swap(kept, read);
            if let Some(ids) = &mut identities {
                ids.swap(kept, read);
            }
        }
        kept = kept.wrapping_add(1);
    }
    vertices.truncate(kept);
    if let Some(ids) = &mut identities {
        ids.truncate(kept);
    }
    // Seam fixup: the ring is closed, so re-check the wrap-around triples
    // (…, last, first) and (last, first, second), collapsing the middle until
    // stable. A simple polygon's seam holds O(1) collinear vertices.
    loop {
        let removes_last = match vertices.as_slice() {
            [first, .., second_last, last] => is_collinear(*second_last, *last, *first),
            _ => false,
        };
        if removes_last {
            vertices.pop();
            if let Some(output_ids) = &mut identities {
                output_ids.pop();
            }
            continue;
        }
        let removes_first = match vertices.as_slice() {
            [first, second, .., last] => is_collinear(*last, *first, *second),
            _ => false,
        };
        if removes_first {
            vertices.remove(0);
            if let Some(output_ids) = &mut identities {
                output_ids.remove(0);
            }
        } else {
            break;
        }
    }
}

pub(super) fn source_identities(
    source_ring: usize,
    vertex_count: usize,
    next_occurrence: &mut usize,
) -> Result<Vec<EarcutCornerId>> {
    let mut identities = Vec::with_capacity(vertex_count);
    for vertex in 0..vertex_count {
        let occurrence = *next_occurrence;
        *next_occurrence = next_occurrence
            .checked_add(1)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        identities.push(EarcutCornerId::source(source_ring, vertex, occurrence));
    }
    Ok(identities)
}

#[cfg(test)]
pub(crate) fn filter_earcut_ring_points(ring: &mut Vec<Point>) {
    dedup_consecutive_points(ring);
    strip_collinear_vertices(ring);
}

pub(crate) fn open_ring<C: Coordinates + ?Sized>(points: &C) -> Vec<Point> {
    let len = points.coord_count();
    let closed = len > 1 && same_point(points.nth_coord(0), points.nth_coord(len.wrapping_sub(1)));
    let keep = if closed { len.wrapping_sub(1) } else { len };
    points.iter_coords().take(keep).collect()
}

pub(crate) fn closed_ring<C: Coordinates + ?Sized>(points: &C) -> Vec<Point> {
    let mut ring = points.iter_coords().collect::<Vec<_>>();
    if let Some(first) = ring.first().copied() {
        ring.push(first);
    }
    ring
}
