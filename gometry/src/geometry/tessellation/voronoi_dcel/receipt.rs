//! Validate embedded Voronoi publication and retain site/cell ownership.

use super::{
    EmbeddedVertices, ExactCellPart, ExactSimpleRing, ExactSubdivision, Point, Result, Ring, Site,
    VoronoiCellReceipt, VoronoiDiagramReceipt, VoronoiRingEdgeRole, VoronoiSiteReceipt, XY,
    ensure_coordseq_vertex_capacity, lex_xy, voronoi_error,
};

pub(super) fn site_receipts(sites: &[Site]) -> Result<VoronoiDiagramReceipt> {
    let mut receipt = VoronoiDiagramReceipt::empty();
    receipt.sites.reserve(sites.len());
    for site in sites {
        let id = u32::try_from(site.id).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        receipt.sites.push(VoronoiSiteReceipt {
            id,
            source_ordinal: site.source_ordinal,
        });
    }
    Ok(receipt)
}

pub(super) fn exact_diagram_receipt(
    sites: &[Site],
    subdivision: &ExactSubdivision,
    parts: &[ExactCellPart],
    exact_to_embedded: &EmbeddedVertices,
    points: &[XY],
) -> Result<VoronoiDiagramReceipt> {
    let mut receipt = site_receipts(sites)?;

    // Check the producer's complete assignment map before dropping it. The
    // embedded graph, not a copied receipt catalogue, owns these identities.
    for (vertex, embedded) in exact_to_embedded.0.iter().enumerate() {
        if let Some(embedded) = embedded {
            points.get(embedded.0 as usize).ok_or_else(|| {
                voronoi_error("receipt assignment is outside the embedded points")
            })?;
            subdivision
                .vertices
                .get(vertex)
                .ok_or_else(|| voronoi_error("receipt vertex is outside the assignment map"))?;
            u32::try_from(vertex).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        }
    }
    for site in sites {
        if let Some(vertex) = subdivision.vertex_at(&site.exact_point)? {
            subdivision
                .vertices
                .get(vertex.0 as usize)
                .ok_or_else(|| voronoi_error("source-site vertex is absent from the receipt"))?;
            u32::try_from(site.id).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        }
    }
    for edge in &subdivision.edges {
        for vertex in edge.endpoints {
            subdivision
                .vertices
                .get(vertex.0 as usize)
                .ok_or_else(|| voronoi_error("edge vertex is absent from the receipt"))?;
        }
    }
    if let Some(last) = subdivision.edges.len().checked_sub(1) {
        u32::try_from(last).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
    }
    if let Some(last) = subdivision.edge_of_slot.len().checked_sub(1) {
        u32::try_from(last).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
    }
    receipt
        .cells
        .extend(parts.iter().map(|part| VoronoiCellReceipt {
            owner: part.owner.0,
        }));
    Ok(receipt)
}

fn exact_ring_edge_roles(
    subdivision: &ExactSubdivision,
    ring: &ExactSimpleRing,
) -> Result<Vec<VoronoiRingEdgeRole>> {
    ring.edges
        .iter()
        .zip(ring.vertices.array_windows::<2>())
        .map(|(&edge_id, &[start, end])| {
            let edge = subdivision.edge(edge_id);
            if edge.endpoints != [start, end] && edge.endpoints != [end, start] {
                return Err(voronoi_error(
                    "published Voronoi ring edge lost its endpoints",
                ));
            }
            Ok(VoronoiRingEdgeRole {
                edge: Some(edge_id.0),
            })
        })
        .collect()
}

pub(super) fn receipt_ring_uses(roles: &[VoronoiRingEdgeRole]) -> Result<()> {
    for role in roles {
        role.edge
            .ok_or_else(|| voronoi_error("published Voronoi edge has no receipt ID"))?;
    }
    Ok(())
}

pub(super) fn embedded_exact_ring(
    subdivision: &ExactSubdivision,
    ring: &ExactSimpleRing,
    exact_to_embedded: &EmbeddedVertices,
    points: &[XY],
) -> Result<(Ring, Vec<VoronoiRingEdgeRole>)> {
    ensure_coordseq_vertex_capacity(ring.vertices.len())?;
    let (_, open_vertices) = ring
        .vertices
        .split_last()
        .expect("simple Voronoi rings are closed");
    let mut coordinates = Vec::with_capacity(ring.vertices.len());
    for &vertex in open_vertices {
        let point = exact_to_embedded.point(vertex, points)?;
        coordinates.push(Point::new_raw_xy(point.x, point.y));
    }
    let mut roles = exact_ring_edge_roles(subdivision, ring)?;
    if open_vertices.len() > 2 {
        let (start, _) = coordinates
            .iter()
            .enumerate()
            .min_by(|(_, left), (_, right)| lex_xy(left.xy(), right.xy()))
            .expect("non-empty ring");
        coordinates.rotate_left(start);
        roles.rotate_left(start);
    }
    let first = *coordinates
        .first()
        .expect("an exact boundary ring has at least three open vertices");
    coordinates.push(first);
    Ok((Ring::closed(coordinates)?, roles))
}
