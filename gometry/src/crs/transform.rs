//! The public coordinate-transform API (`transform`/`transform_coordinates`/
//! `transform_bounds`/`transform_bounds_3d`).
//!
//! These take `&Shape`/`&str`/`&[f64]` and drive the FFI pipeline engine and
//! raw-pointer helpers (which stay private in the parent `crs` module) via
//! `use super::*`; re-exported at `crs` so `crs::transform` callers resolve.

use std::ops::Range;

use crate::crs::{
    CoordSeq, CrsError, GeometryErrorKind, Point, ProjDirection, ProjPipeline, RuntimeState, Shape,
    TRANSFORM_BOUNDS_MAX_DENSIFY, TransformExecution, TransformFailure, TransformOptions,
    TransformPlan, info_with_state, proj_error_message, runtime_state_snapshot,
    transform_in_core_xy_batch, transform_in_core_xy_batch_indexed, with_proj_operation_at,
};
use crate::error::{ErrorKind, Result};
use crate::geographic::{
    CircularInterval, GeodeticPole, GeographicError, GeographicFrame, Latitude, LongitudeWindows,
};
use crate::geometry::numerics::product_sum::ExactSum;
use crate::geometry::{
    CoordRun, CoordWindow, LineSeq, MColumn, MOrdinate, SharedSlice, ZOrdinate, types,
};

mod bounds;
mod domains;
mod output;

pub(super) use bounds::{
    BoundsInterpretation, BoundsSamplePlan, identity_bounds_2d, identity_bounds_3d,
};
pub(crate) use bounds::{
    TransformedBounds3d, transform_bounds, transform_bounds_3d, transform_bounds_3d_many,
    transform_bounds_many,
};
pub(crate) use domains::validate_coordinate_lanes;
pub(super) use domains::{
    map_geographic_conversion_error, transform_in_core_xy_with_domains,
    transform_in_core_xy_with_domains_indexed, transform_in_core_xy_with_domains_indexed_for_shape,
};
pub(crate) use output::TransformOutputPlan;

/// How geometry records use Z under their declared source CRS.
#[derive(Clone, Copy)]
pub(super) enum GeometryOrdinatePolicy {
    /// A two-dimensional source carries Z without supplying it to PROJ.
    Carry,
    /// A compound vertical coordinate transforms independently of horizontal XY.
    SeparateVertical,
    /// Physical three-dimensional coordinates participate in the complete map.
    Physical,
}

pub(crate) fn transform_at(
    shape: &Shape,
    source: &str,
    target: &str,
    state: &RuntimeState,
) -> Result<Shape> {
    TransformPlan::new_with_options_at(
        source,
        target,
        TransformOptions::default(),
        std::sync::Arc::new(state.clone()),
    )?
    .transform_shape(shape)
}

/// Execute independent raw coordinates. A validity lane is an explicit opt-in
/// to masking projection-domain misses; geometry execution is always strict.
pub(crate) fn transform_coordinates(
    source: &str,
    target: &str,
    x: &mut [f64],
    y: &mut [f64],
    zt: crate::ZtLanes<'_>,
    options: TransformOptions,
    valid: Option<&mut [bool]>,
) -> Result<TransformExecution, TransformFailure> {
    let state = runtime_state_snapshot()?;
    let plan = TransformPlan::new_with_options_at(source, target, options, state)?;
    plan.transform_coordinates_indexed_mode(x, y, zt, false, None, valid)
        .map_err(|mut failure| {
            // Local kernels report projection failures without a CRS pair.
            // Keep input validation errors and already labelled PROJ errors intact.
            if matches!(
                failure.error.kind(),
                ErrorKind::Geometry(
                    GeometryErrorKind::Projection(_) | GeometryErrorKind::ProjectionDomain(_)
                )
            ) {
                failure.error = CrsError::wrap_transform(source, target, failure.error);
            }
            failure
        })?;
    Ok(plan.execution())
}

pub(crate) fn apply_operation(
    definition: &str,
    direction: ProjDirection,
    x: &mut [f64],
    y: &mut [f64],
    zt: crate::ZtLanes<'_>,
    valid: Option<&mut [bool]>,
) -> Result<TransformExecution, TransformFailure> {
    let definition = definition.trim();
    if definition.is_empty() {
        return Err(CrsError::invalid("operation definition is required").into());
    }
    let state = runtime_state_snapshot()?;
    let execution = TransformExecution::default();
    let (z, t) = split_lanes(zt);
    domains::validate_coordinate_slices(x, y, z.as_deref(), t.as_deref())?;
    with_proj_operation_at(definition, &state, &execution, |operation| {
        operation.transform_samples_indexed(None, x, y, z, t, direction, &execution, None, valid)
    })?;
    Ok(execution)
}

type SampleLanes<'a> = (Option<&'a mut [f64]>, Option<&'a mut [f64]>);

pub(super) const fn split_lanes(zt: crate::ZtLanes<'_>) -> SampleLanes<'_> {
    match zt {
        crate::Zt::None => (None, None),
        crate::Zt::Z(z) => (Some(z), None),
        crate::Zt::T(t) => (None, Some(t)),
        crate::Zt::Zt { z, t } => (Some(z), Some(t)),
    }
}

pub(super) fn transform_masked_in_core(
    operation: &crate::crs::InCoreTransform,
    source: Option<GeographicFrame>,
    target: Option<GeographicFrame>,
    x: &mut [f64],
    y: &mut [f64],
    mut z: Option<&mut [f64]>,
    mut t: Option<&mut [f64]>,
    valid: &mut [bool],
) -> Result<(), TransformFailure> {
    valid.fill(true);
    if let Some(frame) = source
        && frame != GeographicFrame::crs84()
    {
        frame
            .to_geodesic_lanes_indexed(x, y)
            .map_err(|(index, error)| {
                TransformFailure::at(map_geographic_conversion_error(error), index)
            })?;
    }
    let mut start = 0;
    while start < x.len() {
        let xs = x.get_mut(start..).expect("remaining X samples");
        let ys = y.get_mut(start..).expect("matching Y samples");
        let Err(failure) = transform_in_core_xy_batch_indexed(operation, xs, ys) else {
            break;
        };
        let failure = failure.offset_coordinate(start, x.len());
        let Some(index) = failure
            .coordinate
            .filter(|_| failure.error.is_projection_domain())
        else {
            return Err(failure);
        };
        *valid.get_mut(index).expect("one flag per sample") = false;
        for lane in [
            Some(&mut *x),
            Some(&mut *y),
            z.as_deref_mut(),
            t.as_deref_mut(),
        ]
        .into_iter()
        .flatten()
        {
            *lane.get_mut(index).expect("validated sample index") = f64::NAN;
        }
        start = index.wrapping_add(1);
    }
    if let Some(frame) = target {
        for (index, ((lon, lat), &ok)) in x.iter_mut().zip(y).zip(valid.iter()).enumerate() {
            if ok {
                (*lon, *lat) = frame.xy_from_geodesic(*lon, *lat).map_err(|error| {
                    TransformFailure::at(map_geographic_conversion_error(error), index)
                })?;
            }
        }
    }
    Ok(())
}

pub(crate) fn parse_epsg(value: &str) -> Option<u32> {
    let (authority, code) = value.split_once(':')?;
    authority
        .eq_ignore_ascii_case("EPSG")
        .then(|| code.parse().ok())
        .flatten()
}

pub(crate) fn is_wgs84_lonlat(value: &str) -> bool {
    matches!(parse_epsg(value), Some(4326 | 4979))
}

pub(crate) fn proj_transform_error(error: i32) -> Box<str> {
    if error == 0 {
        "projection returned a non-finite coordinate".into()
    } else {
        proj_error_message(error).into()
    }
}

pub(super) fn transform_proj_shapes_indexed(
    transformer: &ProjPipeline,
    shapes: &[&Shape],
    source_epoch: Option<f64>,
    source_frame: Option<GeographicFrame>,
    ordinate_policy: impl FnOnce() -> Result<GeometryOrdinatePolicy>,
    execution: &crate::crs::TransformExecution,
) -> std::result::Result<Vec<Shape>, TransformFailure> {
    let mut output = TransformOutputPlan::try_new(shapes)?;
    let policy = if output.has_z() {
        ordinate_policy().map_err(TransformFailure::from)?
    } else {
        GeometryOrdinatePolicy::Physical
    };
    if source_epoch.is_none() {
        transformer
            .require_epoch_lane()
            .map_err(TransformFailure::from)?;
    }
    output.execute_indexed(|x, y, z| {
        let mut epoch = source_epoch.map(|epoch| [epoch]);
        transform_geometry_lanes_indexed(
            transformer,
            source_frame,
            x,
            y,
            z,
            epoch.as_mut().map(<[f64; 1]>::as_mut_slice),
            policy,
            execution,
            None,
        )
    })?;
    Ok(output.finish(shapes)?)
}

/// Execute geometry components through the same native adaptive executor.
///
/// A compound two-dimensional horizontal CRS does not acquire a height field
/// from its vertical coordinate. Its XY uses the heightless map, while its Z
/// uses the original record's complete vertical operation. Process both results
/// together per coordinate so neither pass can hide an earlier coordinate error.
pub(super) fn transform_geometry_lanes_indexed(
    transformer: &ProjPipeline,
    source_frame: Option<GeographicFrame>,
    x: &mut [f64],
    y: &mut [f64],
    z: Option<&mut [f64]>,
    t: Option<&mut [f64]>,
    policy: GeometryOrdinatePolicy,
    execution: &TransformExecution,
    mut trace: Option<&mut crate::crs::ProjectionTrace>,
) -> std::result::Result<(), TransformFailure> {
    enum TimeRows<'a> {
        Absent,
        Broadcast { original: f64, slot: &'a mut f64 },
        PerRow(std::slice::IterMut<'a, f64>),
    }

    let z = match policy {
        GeometryOrdinatePolicy::Carry => None,
        GeometryOrdinatePolicy::SeparateVertical | GeometryOrdinatePolicy::Physical => z,
    };
    if !matches!(policy, GeometryOrdinatePolicy::SeparateVertical) || z.is_none() {
        return transformer.transform_default_source_lanes_observed_indexed(
            source_frame,
            x,
            y,
            z,
            t,
            execution,
            trace,
        );
    }
    let z = z.expect("a separately transformed vertical lane");
    debug_assert_eq!(x.len(), y.len());
    debug_assert_eq!(x.len(), z.len());
    let time_count = t.as_ref().map(|times| times.len());
    debug_assert!(time_count.is_none_or(|count| count == 1 || count == x.len()));
    let mut times = match t {
        None => TimeRows::Absent,
        Some([slot]) => TimeRows::Broadcast {
            original: *slot,
            slot,
        },
        Some(times) => TimeRows::PerRow(times.iter_mut()),
    };
    for (index, ((x, y), z)) in x.iter_mut().zip(y).zip(z).enumerate() {
        // Both operations see the same original time. Only a completed pair
        // may publish the physical lane, including to a shared broadcast slot.
        let (source_time, time_slot) = match &mut times {
            TimeRows::Absent => (None, None),
            TimeRows::Broadcast { original, slot } => {
                let output: &mut f64 = slot;
                (Some(*original), Some(output))
            },
            TimeRows::PerRow(rows) => {
                let slot = rows.next().expect("one admitted time per coordinate");
                (Some(*slot), Some(slot))
            },
        };
        let mut physical_x = [*x];
        let mut physical_y = [*y];
        let mut physical_z = [*z];
        let mut physical_time = source_time.map(|t| [t]);
        let mut vertical = |trace: Option<&mut crate::crs::ProjectionTrace>| {
            transformer.transform_default_source_lanes_observed_indexed(
                source_frame,
                &mut physical_x,
                &mut physical_y,
                Some(&mut physical_z),
                physical_time.as_mut().map(<[f64; 1]>::as_mut_slice),
                execution,
                trace,
            )
        };
        if let Some(trace) = trace.as_deref_mut() {
            trace.capture_original_z(|trace| vertical(Some(trace)))
        } else {
            vertical(None)
        }
        .map_err(|failure| TransformFailure::at(failure.error, index))?;
        let mut horizontal_x = [*x];
        let mut horizontal_y = [*y];
        let mut horizontal_time = source_time.map(|t| [t]);
        transformer
            .transform_default_source_lanes_observed_indexed(
                source_frame,
                &mut horizontal_x,
                &mut horizontal_y,
                None,
                horizontal_time.as_mut().map(<[f64; 1]>::as_mut_slice),
                execution,
                trace.as_deref_mut(),
            )
            .map_err(|failure| TransformFailure::at(failure.error, index))?;
        *x = horizontal_x[0];
        *y = horizontal_y[0];
        *z = physical_z[0];
        if let (Some(slot), Some([value])) = (time_slot, physical_time) {
            *slot = value;
        }
    }
    Ok(())
}
