//! Geographic set and linework construction from one admitted native quotient.
//!
//! Complete source cells precede selection; original field requests are
//! resolved before literal publication into scalar or array storage.

pub(in crate::geometry) use super::linework::QProducer;

mod publish;
mod repair;
pub(in crate::geometry) use publish::{
    exact_geographic_boundary, exact_geographic_boundary_pending_row,
    exact_geographic_contact_pair, exact_geographic_overlay, exact_geographic_overlay_pending_row,
};
pub(in crate::geometry) use repair::repair_chart_regions;

pub(in crate::geometry) mod producer_drawing;
pub(crate) use producer_drawing::exact_geographic_polygonize_full_from_shapes;
pub(in crate::geometry) use producer_drawing::{
    exact_geographic_linework_drawing_from_shapes, exact_geographic_linework_from_shapes,
    exact_geographic_linework_pending_row,
};

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "Result propagates geometry setup errors; assertions check published linework and polygon diagnostics"
)]
mod pooled_linework_tests;
