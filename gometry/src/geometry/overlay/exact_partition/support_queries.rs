use super::{
    ExactPartition, ExactSourceInventory, ExpansionBudget, NodeId, PolygonOccupancy, Result, Shape,
};
use crate::geometry::output::build_certified_shape;

impl ExactSourceInventory {
    /// Measure the occupied Cartesian support without serializing rounded
    /// boundary coordinates. Face selection follows the same stored-ring
    /// winding fold as ordinary overlay; the selected homogeneous face
    /// integrals are rounded as one exact sum before ordinary unit scaling.
    #[expect(
        clippy::indexing_slicing,
        reason = "face, dart, twin, and node IDs address vectors built by this partition's checked topology"
    )]
    pub(in crate::geometry) fn occupied_cartesian_area(
        &self,
        partition: &ExactPartition<'_>,
        scale: f64,
    ) -> Result<f64> {
        debug_assert_eq!(
            self.operand_count(),
            1,
            "occupied area is an operation over one composed operand"
        );
        let (topology, edges) = partition.local_topology()?;
        let global = partition.global_faces(&topology, &edges)?;
        let winding_rings = self.winding_source_rings();
        let mut selected = Vec::with_capacity(global.count as usize);
        selected.resize(global.count as usize, false);
        let mut occupancy = PolygonOccupancy::new(self, false);
        if let Some((_, seed)) = &partition.winding_seed {
            occupancy.seed(seed)?;
        }
        partition.visit_face_windings_with_hook(
            &topology,
            &edges,
            &global,
            &winding_rings,
            self.ring_count(),
            &mut occupancy,
            |winding, ring, direction, occupancy| {
                occupancy.cross(winding, ring, direction);
                Ok(())
            },
            |face, _, occupancy| {
                selected[face as usize] = occupancy.operand_occupied(0);
                Ok(())
            },
        )?;
        crate::geometry::ExactRationalArea::measure(scale, |area| {
            for (walk, &[start, end]) in topology.face_starts.array_windows::<2>().enumerate() {
                if !selected[global.walk_faces[walk] as usize] {
                    continue;
                }
                let range = start as usize..end as usize;
                for &slot in &topology.face_slots[range] {
                    let slot = slot as usize;
                    let twin_face = global.walk_faces[topology.opposite_face(slot) as usize];
                    if selected[twin_face as usize] {
                        continue;
                    }
                    area.add_homogeneous_cross(
                        &*partition.exact(NodeId(topology.owners[slot]))?,
                        &*partition.exact(NodeId(topology.targets[slot]))?,
                    )?;
                }
            }
            Ok(())
        })
    }

    /// Serialize the occupied Cartesian support from the same selected faces
    /// used by the exact fill selection. The caller may reuse this
    /// named owner for metrics whose conversion is not planar, such as the
    /// geographic area metric.
    pub(in crate::geometry) fn occupied_cartesian_support(
        &self,
        partition: &ExactPartition<'_>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        let (points, lines, polygons) = self.overlay_parts_with_fill(
            partition,
            crate::geometry::OverlayOp::Union,
            "area",
            budget,
        )?;
        build_certified_shape(points, lines, polygons)
    }
}

pub(crate) fn occupied_cartesian_area(shape: &Shape) -> Result<f64> {
    occupied_cartesian_area_scaled(shape, 1.0)
}

pub(crate) fn occupied_cartesian_area_scaled(shape: &Shape, scale: f64) -> Result<f64> {
    use std::ops::ControlFlow;

    use crate::geometry::sources::SourcePathKind;
    use crate::geometry::{
        Bounds, GeometryErrorKind, GeometryKind, circular_arc,
        for_each_overlapping_bounds_cross_pair, for_each_overlapping_bounds_pair,
    };
    let (inventory, curved) = ExactSourceInventory::from_occupied_area_shape(shape)?;
    let parcel_area = |parcel: &Shape| {
        if scale.to_bits() == 1.0_f64.to_bits() {
            Ok(parcel.area())
        } else {
            crate::geometry::shape_area_scaled(parcel, scale)
        }
    };
    // With no competing areal support, no enclosure is needed. The value
    // uses the same analytic ring measurement as a standalone curved parcel.
    if let ([only], None) = (curved.as_slice(), &inventory) {
        return parcel_area(only);
    }
    let mut area = 0.0;
    if !curved.is_empty() {
        let curved_bounds = curved
            .iter()
            .map(|parcel| circular_arc::surface_support_bounds(parcel))
            .collect::<Result<Vec<_>>>()?;
        let intersects_area = |left: Bounds, right: Bounds| {
            if left.maxx() <= right.minx()
                || right.maxx() <= left.minx()
                || left.maxy() <= right.miny()
                || right.maxy() <= left.miny()
            {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        };
        let overlap = || {
            GeometryErrorKind::curve_or_surface(
                "area of a collection with potentially overlapping surfaces",
                GeometryKind::CurvePolygon,
            )
        };
        if for_each_overlapping_bounds_pair(&curved_bounds, |i, j| {
            intersects_area(
                *curved_bounds.get(i).expect("sweep ordinal"),
                *curved_bounds.get(j).expect("sweep ordinal"),
            )
        })?
        .is_break()
        {
            return Err(overlap());
        }
        if let Some(inventory) = &inventory {
            let straight: Vec<_> = inventory
                .source_catalog
                .paths
                .iter()
                .filter_map(|path| {
                    matches!(path.kind, SourcePathKind::Ring { hole: false, .. })
                        .then(|| Bounds::from_coords(&path.coordinates))
                        .flatten()
                })
                .collect();
            if for_each_overlapping_bounds_cross_pair(&curved_bounds, &straight, |i, j| {
                intersects_area(
                    *curved_bounds.get(i).expect("curve sweep ordinal"),
                    *straight.get(j).expect("patch sweep ordinal"),
                )
            })?
            .is_break()
            {
                return Err(overlap());
            }
        }
        for parcel in curved {
            area += parcel_area(parcel)?;
        }
    }
    if let Some(inventory) = inventory {
        let mut budget = ExpansionBudget::new("area", "exact partition");
        let partition = inventory.partition(&mut budget)?;
        area += inventory.occupied_cartesian_area(&partition, scale)?;
    }
    Ok(area)
}

pub(crate) fn occupied_cartesian_support(shape: &Shape) -> Result<Shape> {
    let inventory = ExactSourceInventory::from_shapes_xy(&[shape])?;
    let mut budget = ExpansionBudget::new("area", "exact partition");
    let partition = inventory.partition(&mut budget)?;
    inventory.occupied_cartesian_support(&partition, &mut budget)
}

#[cfg(test)]
pub(crate) fn cartesian_support_nonempty(shape: &Shape) -> Result<bool> {
    let inventory = ExactSourceInventory::from_shapes_xy(&[shape])?;
    let mut budget = ExpansionBudget::new("support", "exact partition");
    let partition = inventory.partition(&mut budget)?;
    let (topology, edges) = partition.local_topology()?;
    let global = partition.global_faces(&topology, &edges)?;
    let cells = inventory.select_cells(
        &partition,
        &topology,
        &edges,
        &global,
        crate::geometry::OverlayOp::Union,
        false,
    )?;
    Ok(cells.faces.iter().any(|&value| value)
        || cells.spans.iter().any(|&value| value)
        || cells.nodes.iter().any(|&value| value))
}
