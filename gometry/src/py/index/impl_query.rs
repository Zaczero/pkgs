use super::{planar_geographic_query_requires_full_scan, shape_pruner_point};
use crate::CsrBuilder;
use crate::geometry::storage::ValidityMask;
use crate::geometry::{PreparedPlan, TopologyDomain};
use crate::predicates::engine::PredicateSpec;
use crate::py::index::{
    AABB, BatchResult, Bounds, DistanceUnit, DwithinDistance, GeodesicBoxPruner,
    GeodesicIndexPruner, GeodesicPruner, IndexEntry, IndexEnvelope, IndexPredicate,
    IndexRowOperation, MetricSelection, Point, PointRows, Predicate, PreparedIndexQuery,
    PyGeometry, PyGeometryArray, PySpatialIndex, QueryDomain, RowMatches, Shape, ShapeData,
    ShapeRow, Space, bounds_envelope, crs, csr_rows, index_bounds, index_envelopes,
    pair_dwithin_planar, point_from_bounds, retain_row, sort_unique_row_ids,
};

mod candidates;
mod domain;
mod dwithin;
mod join;
mod points;
mod refine;
#[cfg(test)]
mod tests;

use candidates::candidate_policy;
use domain::admitted_query;
