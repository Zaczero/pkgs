//! Continuous planar Hausdorff distance with a certified error bound.

mod bounded;

pub(crate) use bounded::inradius::directed_inradius_scaled;
pub(in crate::geometry) use bounded::inradius::selected_gap_is_small;
pub(crate) use bounded::symmetric::{
    distance as hausdorff_distance, line_columns as hausdorff_distance_line_columns,
    line_columns_batch as hausdorff_distance_line_columns_batch,
};
#[cfg(test)]
pub(crate) use bounded::{
    CLEARANCE_INDEX_EXACT, CLEARANCE_INDEX_ITEMS, CLEARANCE_INDEX_NODES, CLEARANCE_INDEX_SUPPORTS,
};
pub(crate) use bounded::{
    DirectedOptimizationResult, PreparedSupport, cartesian_feature_clearance,
};
