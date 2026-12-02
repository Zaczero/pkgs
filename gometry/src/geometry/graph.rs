//! Shared graph traversal and face-linking primitives.

mod dart_incidence;
mod face_walk;
mod faces;
mod linework;
mod rays;
pub(in crate::geometry) mod row_sets;
mod selection;
pub(in crate::geometry) mod support;
mod windings;

pub(in crate::geometry) use dart_incidence::DartIncidence;
pub(in crate::geometry) use face_walk::{FaceArc, FaceDual, FaceWalkStep, GlobalFaceWalk};
pub(in crate::geometry) use faces::{
    GlobalFaces, graph_global_faces_with_work, prefix_contact_offsets, visit_component_faces,
};
pub(in crate::geometry) use linework::{
    LineworkPartition, coarsened_faces, dangling_spans, linework_partition,
};
#[cfg(test)]
pub(in crate::geometry) use rays::shoot_left_vector_reference;
pub(in crate::geometry) use rays::{
    RayAxis, RayPoints, RayPointsWithWork, compare_classified_departures_with_work,
    compare_departures_with_work, departure_half_with_work, shoot_left, shoot_left_with_work,
};
#[cfg(test)]
pub(in crate::geometry) use rays::{graph_ray_orientations, reset_graph_ray_orientations};
#[cfg(test)]
pub(in crate::geometry) use selection::FaceLabel;
pub(in crate::geometry) use selection::{
    ArealLayout, CellSelection, CellTopology, CellWalk, SelectedLayout, SourceCell, directed_nodes,
    forward_dart, partition_layouts, restricted_row_layouts, selected_areal_layout,
    selected_layout, selected_layout_with_components, selected_layout_with_components_and_work,
    selected_layout_with_work, selected_lines, selected_row_layouts, try_forward_dart,
};
pub(in crate::geometry) use windings::{RingWindings, WindingDeltaBuilder};
