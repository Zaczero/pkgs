//! Selected geographic support and source-normal metric constructions.
//!
//! Native support owns membership; original parameters own normal sampling and
//! fields. Travel reuses the metric disk's scale-preserving selected-surface
//! primitive; a rendered chord never becomes the source curve.

use super::metric_disk::DiskAccuracy;
use crate::crs::ResolvedMetric;
use crate::error::Result;
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission, Space};
use crate::geometry::{BufferSide, ExpansionBudget, NativeChartSource, Shape};

mod areal;
mod band;
mod clean;
mod clip;
mod clip_contact;
mod contact;
mod curves;
mod drawing;
mod fields;
mod joins;
mod normal;
mod raw;
mod region;
mod source;
mod stroke;
mod style;

pub(crate) use normal::normal_edge_offset;
pub(crate) use raw::geographic_raw_offset;
pub(crate) use stroke::{
    GeographicBufferOptions, GeographicOffsetOptions, geographic_clean_offset,
};

/// Select the native source-model owner before constructing a physical buffer.
pub(crate) fn geographic_buffer(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicBufferOptions,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    match space.model() {
        GeometryModel::Chart => {
            let ResolvedMetric::Geodesic(metric) = resolved else {
                return Ok(None);
            };
            if let Some(result) = stroke::affine_buffer(original, resolved, space, options, budget)?
            {
                return Ok(Some(result));
            }
            if !matches!(options.side, BufferSide::Both) || options.distance == 0.0 {
                return Ok(None);
            }
            ReinterpretationAdmission::Chart(metric.frame).row(original.into())?;
            DiskAccuracy::new(options.tolerance, false)?;
            let source = NativeChartSource::build(original, metric.frame)?;
            let query = source.query()?;
            band::buffer(&query, metric, &options, budget)
        },
        GeometryModel::Spherical => {
            stroke::spherical_buffer(original, resolved, space, options, budget)
        },
        GeometryModel::Planar => stroke::affine_buffer(original, resolved, space, options, budget),
    }
}
