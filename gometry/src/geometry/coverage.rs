//! Polygonal-coverage validation, shared-boundary simplification and cleaning.
//!
//! Ordered rows retain their geometry model, source ordinates and ownership.
//! Valid coverages have individually valid rows, disjoint interiors and matched
//! shared interfaces. Optional gap comparisons use the selected metric.
//!
//! Validation stages an edge map: every boundary segment of every row, keyed
//! by its undirected endpoints. A segment that appears in two rows is a
//! *matched* interface (exactly shared linework — the coverage contract);
//! everything else is candidate exterior boundary, and the validator checks
//! that it genuinely stays exterior to every other row. Topology consumers
//! then use the exact partition as their sole incidence owner.

use std::cmp::Reverse;

pub(crate) use rstar::AABB;

pub(crate) use crate::collections::{HashMap, HashMapExt};
use crate::error::Result;

/// Lazy selected measurement, independent of original-CRS ordinate transport.
pub(crate) type CoverageMetricAccess<'a> = dyn Fn() -> Result<&'a crate::crs::ResolvedMetric> + 'a;

mod clean;
mod components;
mod rank;
mod simplify;
mod validate;
#[cfg(test)]
pub(crate) use clean::coverage_clean;
pub(crate) use clean::{
    CoverageCleanOutput, CoverageOverlapRule, coverage_clean_output, coverage_union_packed_xy,
    coverage_union_topo,
};
pub(in crate::geometry) use components::{GapComponents, uncovered_components};
pub(crate) use rank::{
    ScaledLength, ScaledLengthSum, longest_border_ranked_owner, scaled_point_distance,
};
pub(in crate::geometry) use simplify::{
    TopologyGuard, coverage_simplify_protected, original_span_window, original_window_priority,
    simplify_chain_guarded, simplify_chain_guarded_with_try_remove,
    simplify_chain_kept_with_try_remove, triangle_area,
};
pub(crate) use simplify::{vw_area_tolerance, *};
#[cfg(test)]
pub(crate) use validate::coverage_invalid_edges;
#[cfg(test)]
pub(crate) use validate::coverage_invalid_edges_geographic_analysis;
pub(crate) use validate::{
    coverage_invalid_edges_geographic_finished, coverage_invalid_edges_measured, coverage_is_valid,
    coverage_is_valid_with_domain, coverage_rows, valid_coverage_rows, validate_polygonal_rows,
    visit_invalid_segments,
};
