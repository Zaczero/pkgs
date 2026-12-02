use crate::error::Result;
use crate::geographic::{
    ComputedEdgeIntent, ComputedLongitudeRelation, ComputedVertexIntent, GeographicFrame,
    publish_computed_chain, publish_computed_chain_with_vertex_intents,
    publish_computed_chain_with_vertex_intents_and_samples,
};
use crate::geometry::{
    ChartMetric, CoordSeq, Coordinates as _, ExpansionBudget, GeometryErrorKind, LineSeq, Polygon,
    Ring, RootMetricState, Shape, ShapeCountQuery, SourceArcContext,
    computed_native_sample_ordinates,
};
use crate::work::Unmetered;

pub(crate) type PolygonPartEdgeRoles = Vec<Vec<Vec<bool>>>;

mod chains;
mod polygons;
mod raw;
mod tessellation;

pub(crate) use chains::{map_computed_shape_chains, publish_native_computed_chain};
pub(crate) use polygons::publish_polygon_parts_with_edge_roles;
#[cfg(test)]
pub(super) use polygons::publish_polygon_with_edge_roles;
pub(crate) use raw::{
    publish_raw_computed_shape, publish_raw_computed_shape_with_budget_and_context,
    publish_raw_computed_shape_with_context, publish_stored_computed_shape,
};
pub(crate) use tessellation::{PublishedTriangleVertices, publish_mesh_publication_for_domain};

#[cfg(test)]
mod tests;
