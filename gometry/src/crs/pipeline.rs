//! The libPROJ transform-pipeline engine (`impl ProjPipeline`).
//!
//! Wraps a cached `PJ` transformation object and runs coordinate transforms
//! (XY/XYZ/XYZT lanes). Reaches the FFI primitives, thread-local caches, and
//! error helpers in the parent `crs` module via `use super::*`.

use super::transform::map_geographic_conversion_error;
use crate::crs::{
    CrsError, GeometryErrorKind, OperationInfo, OwnedPj, ProjArea, ProjContext, ProjDirection,
    ProjPipeline, ProjTransformOptions, RuntimeState, TransformExecution, TransformFailure,
    TransformOptions, create_crs_transform_object, cstring, operation_info_from_pj,
    preserve_resource_error, proj_context_error_message, proj_transform_error, ptr,
};
use crate::error::{CrsReason, Result};
use crate::geographic::{GeographicFrame, Latitude};

mod observations;
pub(crate) use observations::ProjectionTrace;
#[cfg(test)]
pub(crate) use observations::TracePass;

/// Classify the failing coordinate's status, never a translated diagnostic.
fn map_proj_transform_error(error: i32) -> crate::error::Error {
    if error == proj_sys::GOMETRY_PROJ_MISSING_GRID {
        // The native selector established that the best operation needs an
        // unavailable grid. Retain the original NO_OPERATION wording.
        return GeometryErrorKind::projection_failure(
            CrsReason::MissingGrid,
            proj_transform_error(proj_sys::PROJ_ERR_COORD_TRANSFM_NO_OPERATION as i32),
        );
    }
    let reason = match u32::try_from(error).ok() {
        Some(proj_sys::PROJ_ERR_COORD_TRANSFM_OUTSIDE_PROJECTION_DOMAIN) => {
            return GeometryErrorKind::projection_domain(proj_transform_error(error));
        },
        Some(proj_sys::PROJ_ERR_COORD_TRANSFM_MISSING_TIME) => {
            return GeometryErrorKind::projection_failure(
                CrsReason::MissingEpoch,
                "transform requires a coordinate epoch; pass t= or source_epoch=".into(),
            );
        },
        Some(proj_sys::PROJ_ERR_COORD_TRANSFM_INVALID_COORD) => CrsReason::InvalidCoordinate,
        Some(
            proj_sys::PROJ_ERR_COORD_TRANSFM_NO_OPERATION | proj_sys::PROJ_ERR_OTHER_NO_INVERSE_OP,
        ) => CrsReason::OperationUnavailable,
        Some(proj_sys::PROJ_ERR_INVALID_OP_FILE_NOT_FOUND_OR_INVALID) => {
            CrsReason::ResourceUnavailable
        },
        _ => CrsReason::Other,
    };
    GeometryErrorKind::projection_failure(reason, proj_transform_error(error))
}

impl ProjPipeline {
    pub(crate) fn new_with_state(
        source: &str,
        target: &str,
        options: &TransformOptions,
        state: &RuntimeState,
    ) -> Result<Self> {
        let source_crs = cstring(source)?;
        let target_crs = cstring(target)?;
        let area = options.area_of_interest.map(ProjArea::new).transpose()?;
        let transform_options = ProjTransformOptions::new(options)?;
        let context = ProjContext::new_with_state(state).map_err(|error| {
            preserve_resource_error(error, |error| {
                CrsError::transform_create(source, target, error.to_string())
            })
        })?;
        if !options.force_over {
            super::proj_env::enable_default_angular_units(&context).map_err(|error| {
                preserve_resource_error(error, |error| {
                    CrsError::transform_create(source, target, error.to_string())
                })
            })?;
        }
        let source_transform_object =
            create_crs_transform_object(&context, &source_crs, source, options.source_epoch)?;
        let target_transform_object =
            create_crs_transform_object(&context, &target_crs, target, options.target_epoch)?;
        // SAFETY: DOC-H. Typed live context/objects; area/options valid-or-null
        // per PROJ C API; returns uniquely owned PJ or null.
        let raw = unsafe {
            proj_sys::proj_create_crs_to_crs_from_pj(
                context.as_ptr(),
                source_transform_object.as_ptr(),
                target_transform_object.as_ptr(),
                area.as_ref().map_or(ptr::null_mut(), ProjArea::as_ptr),
                transform_options.as_ptr(),
            )
        };
        // SAFETY: non-null return is uniquely owned by the caller.
        let Some(raw) = (unsafe { OwnedPj::try_from_owned(raw) }) else {
            let message = proj_context_error_message(&context);
            return Err(CrsError::operation_unavailable(source, target, message));
        };
        // SAFETY: DOC-H. Typed context + owned raw; returns uniquely owned
        // normalized transform or null.
        let transform =
            unsafe { proj_sys::proj_normalize_for_visualization(context.as_ptr(), raw.as_ptr()) };
        // SAFETY: non-null return is uniquely owned.
        let Some(transform) = (unsafe { OwnedPj::try_from_owned(transform) }) else {
            return Err(CrsError::transform_create(
                source,
                target,
                "PROJ could not normalize the CRS operation for X/Y order",
            ));
        };
        if !options.force_over {
            // SAFETY: the normalized operation and original endpoint CRS
            // objects are live, uniquely owned by this constructor, and share
            // the creating context until it is moved into `Self`.
            unsafe {
                proj_sys::gometry_proj_configure_default_noop_phase(
                    context.as_ptr(),
                    transform.as_ptr(),
                    source_transform_object.as_ptr(),
                    target_transform_object.as_ptr(),
                );
            }
        }
        Ok(Self { transform, context })
    }

    pub(crate) fn requires_coordinate_epoch(&self) -> bool {
        // SAFETY: DOC-H. Typed self owners on creating thread.
        unsafe {
            proj_sys::proj_coordoperation_requires_per_coordinate_input_time(
                self.context.as_ptr(),
                self.transform.as_ptr(),
            ) != 0
        }
    }

    pub(crate) fn require_epoch_lane(&self) -> Result<()> {
        if self.requires_coordinate_epoch() {
            return Err(CrsError::MissingEpoch.into());
        }
        Ok(())
    }

    /// Transform one target-pole probe in the inverse direction. A projection
    /// domain miss means that this physical pole has no inverse in the
    /// operation; every other failure remains an error.
    pub(crate) fn transform_xy_probe(
        &self,
        x: f64,
        y: f64,
        epoch: Option<f64>,
        direction: ProjDirection,
        execution: &TransformExecution,
    ) -> Result<Option<(f64, f64)>> {
        if !x.is_finite() || !y.is_finite() {
            return Err(GeometryErrorKind::NonFiniteCoordinate.into());
        }
        let mut x_lane = [x];
        let mut y_lane = [y];
        let mut t_lane = epoch.map(|epoch| [epoch]);
        match self.transform_lanes(
            &mut x_lane,
            &mut y_lane,
            None,
            t_lane.as_mut().map(<[f64; 1]>::as_mut_slice),
            direction,
            execution,
        ) {
            Ok(()) => Ok(Some((x_lane[0], y_lane[0]))),
            Err(error) if error.is_projection_domain() => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn from_definition_with_state(
        definition: &str,
        state: &RuntimeState,
    ) -> Result<Self> {
        let definition = cstring(definition)?;
        let context = ProjContext::new_with_state(state).map_err(|error| {
            preserve_resource_error(error, |error| {
                CrsError::crs_create(definition.to_string_lossy().into_owned(), error.to_string())
            })
        })?;
        // SAFETY: DOC-H. Typed live context; definition is a live CString;
        // returns uniquely owned PJ or null.
        let transform = unsafe { proj_sys::proj_create(context.as_ptr(), definition.as_ptr()) };
        // SAFETY: non-null return is uniquely owned.
        let Some(transform) = (unsafe { OwnedPj::try_from_owned(transform) }) else {
            // SAFETY: this live context belongs to the failed operation on
            // the current thread. Inspect its status before formatting text.
            let status = unsafe { proj_sys::proj_context_errno(context.as_ptr()) };
            let reason = if u32::try_from(status).ok()
                == Some(proj_sys::PROJ_ERR_INVALID_OP_FILE_NOT_FOUND_OR_INVALID)
            {
                CrsReason::ResourceUnavailable
            } else {
                CrsReason::OperationUnavailable
            };
            return Err(CrsError::Create {
                crs: definition.to_string_lossy().into_owned().into(),
                message: proj_context_error_message(&context).into(),
                reason,
            }
            .into());
        };
        Ok(Self { transform, context })
    }

    /// Execute a strict batch with equal-length XY, optional height and an
    /// optional epoch column or single broadcast epoch.
    pub(crate) fn transform_lanes(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        z: Option<&mut [f64]>,
        t: Option<&mut [f64]>,
        direction: ProjDirection,
        execution: &TransformExecution,
    ) -> Result<()> {
        self.transform_lanes_indexed(x, y, z, t, direction, execution, None)
            .map_err(|failure| failure.error)
    }

    /// Execute either native direction with optional same-call stage observations.
    ///
    /// Lane admission precedes the one ordinary executor; an observer neither
    /// selects a different operation nor changes its direction or error policy.
    pub(crate) fn transform_lanes_indexed(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        z: Option<&mut [f64]>,
        t: Option<&mut [f64]>,
        direction: ProjDirection,
        execution: &TransformExecution,
        trace: Option<&mut ProjectionTrace>,
    ) -> std::result::Result<(), TransformFailure> {
        validate_lane_lengths(x, y, z.as_deref(), t.as_deref())?;
        self.transform_lanes_validated_indexed(x, y, z, t, direction, execution, trace, None)
    }

    /// Validate default CRS-plan source latitudes before PROJ overwrites their
    /// lanes. If a later latitude is invalid, run only its already-admitted
    /// prefix so an earlier PROJ failure keeps precedence.
    pub(crate) fn transform_default_source_lanes_indexed(
        &self,
        source_frame: Option<GeographicFrame>,
        x: &mut [f64],
        y: &mut [f64],
        z: Option<&mut [f64]>,
        t: Option<&mut [f64]>,
        execution: &TransformExecution,
    ) -> std::result::Result<(), TransformFailure> {
        self.transform_default_source_lanes_observed_indexed(
            source_frame,
            x,
            y,
            z,
            t,
            execution,
            None,
        )
    }

    /// Run the same source admission and executor with optional native projection
    /// observations. Whole-curve consumers capture one source sample per call;
    /// collecting an event never admits its surrounding curve or interior.
    pub(crate) fn transform_default_source_lanes_observed_indexed(
        &self,
        source_frame: Option<GeographicFrame>,
        x: &mut [f64],
        y: &mut [f64],
        z: Option<&mut [f64]>,
        t: Option<&mut [f64]>,
        execution: &TransformExecution,
        trace: Option<&mut ProjectionTrace>,
    ) -> std::result::Result<(), TransformFailure> {
        self.transform_samples_indexed(
            source_frame,
            x,
            y,
            z,
            t,
            ProjDirection::Forward,
            execution,
            trace,
            None,
        )
    }

    /// Independent samples may opt into domain misses. All other failures,
    /// including invalid source latitudes, still stop at the first fatal sample.
    pub(super) fn transform_samples_indexed(
        &self,
        source_frame: Option<GeographicFrame>,
        x: &mut [f64],
        y: &mut [f64],
        z: Option<&mut [f64]>,
        t: Option<&mut [f64]>,
        direction: ProjDirection,
        execution: &TransformExecution,
        trace: Option<&mut ProjectionTrace>,
        valid: Option<&mut [bool]>,
    ) -> Result<(), TransformFailure> {
        fn prefix(lane: &mut [f64], len: usize) -> &mut [f64] {
            lane.get_mut(..len)
                .expect("validated column covers the admitted prefix")
        }
        validate_lane_lengths(x, y, z.as_deref(), t.as_deref())?;
        if valid.as_ref().is_some_and(|mask| mask.len() != x.len()) {
            return Err(
                GeometryErrorKind::projection("transform validity lane length mismatch").into(),
            );
        }
        let invalid = source_frame.and_then(|frame| Latitude::first_invalid(frame, y));
        let len = invalid.as_ref().map_or(x.len(), |(index, _)| *index);
        self.transform_lanes_validated_indexed(
            prefix(x, len),
            prefix(y, len),
            z.map(|lane| prefix(lane, len)),
            t.map(|lane| {
                if lane.len() == 1 {
                    lane
                } else {
                    prefix(lane, len)
                }
            }),
            direction,
            execution,
            trace,
            valid.map(|mask| mask.get_mut(..len).expect("one flag per sample")),
        )?;
        if let Some((index, error)) = invalid {
            return Err(TransformFailure::at(
                map_geographic_conversion_error(error),
                index,
            ));
        }
        Ok(())
    }

    fn transform_lanes_validated_indexed(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        mut z: Option<&mut [f64]>,
        mut t: Option<&mut [f64]>,
        direction: ProjDirection,
        execution: &TransformExecution,
        mut trace: Option<&mut ProjectionTrace>,
        valid: Option<&mut [bool]>,
    ) -> std::result::Result<(), TransformFailure> {
        let Some((source_epoch, target_epoch)) = execution.point_motion() else {
            return self
                .transform_lanes_once_indexed(x, y, z, t, direction, execution, trace, valid);
        };
        if valid.is_some() {
            return Err(GeometryErrorKind::projection(
                "geometry motion requires complete coordinates",
            )
            .into());
        }
        let (source_epoch, target_epoch, inverse) = match direction {
            ProjDirection::Forward => (source_epoch, target_epoch, 0),
            ProjDirection::Inverse => (target_epoch, source_epoch, 1),
        };
        let broadcast_time = t
            .as_deref()
            .filter(|lane| lane.len() == 1)
            .map(|lane| *lane.first().expect("a broadcast lane contains one value"));
        let mut final_broadcast = broadcast_time;
        for index in 0..x.len() {
            let end = index.wrapping_add(1);
            let mut local_time = broadcast_time.map(|value| [value]);
            let time = local_time
                .as_mut()
                .map(<[f64; 1]>::as_mut_slice)
                .or_else(|| {
                    t.as_deref_mut().map(|lane| {
                        lane.get_mut(index..end)
                            .expect("validated time lane contains each coordinate")
                    })
                });
            let height = z.as_deref_mut().map(|lane| {
                lane.get_mut(index..end)
                    .expect("validated height lane contains each coordinate")
            });
            self.transform_lanes_once_indexed(
                x.get_mut(index..end)
                    .expect("validated X lane contains each coordinate"),
                y.get_mut(index..end)
                    .expect("validated Y lane contains each coordinate"),
                height,
                time,
                direction,
                execution,
                trace.as_deref_mut(),
                None,
            )
            .map_err(|failure| failure.offset_coordinate(index, end))?;
            // SAFETY: The cached PJ is live and thread-confined. Its immediately
            // preceding synchronous transform selected the candidate inspected
            // here; the helper borrows that candidate without retaining it.
            let selected_motion = unsafe {
                proj_sys::gometry_proj_selected_point_motion(
                    self.transform.as_ptr(),
                    source_epoch,
                    target_epoch,
                    inverse,
                )
            };
            if selected_motion == 0 {
                return Err(TransformFailure::at(
                    GeometryErrorKind::projection_failure(
                        CrsReason::OperationUnavailable,
                        "the selected coordinate operation does not provide the requested point motion".into(),
                    ),
                    index,
                ));
            }
            if let Some([value]) = local_time {
                final_broadcast = Some(value);
            }
        }
        if let (Some(lane), Some(value)) = (t, final_broadcast) {
            *lane
                .first_mut()
                .expect("a broadcast lane contains one value") = value;
        }
        Ok(())
    }

    /// Check the status of each point before the next point can replace it.
    fn transform_lanes_once_indexed(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        z: Option<&mut [f64]>,
        t: Option<&mut [f64]>,
        direction: ProjDirection,
        execution: &TransformExecution,
        mut trace: Option<&mut ProjectionTrace>,
        valid: Option<&mut [bool]>,
    ) -> Result<(), TransformFailure> {
        // Recheck the actual slices passed to FFI, including any prefix or
        // single-coordinate views selected after admission.
        validate_lane_lengths(x, y, z.as_deref(), t.as_deref())?;
        if x.is_empty() {
            return Ok(());
        }
        super::record_transform_engine(false);
        self.context.clear_diagnostic();
        let mut selected = -1;
        let mut error = 0;
        let data: *mut std::ffi::c_void = trace
            .as_deref_mut()
            .map_or(ptr::null_mut(), |trace| ptr::from_mut(trace).cast());
        let observer: proj_sys::StageObserver =
            (!data.is_null()).then_some(observations::capture_stage);
        let nt = t.as_ref().map_or(0, |lane| lane.len());
        let validity = match valid {
            None => ptr::null_mut(),
            Some(mask) if mask.len() == x.len() => mask.as_mut_ptr().cast::<u8>(),
            Some(_) => {
                return Err(GeometryErrorKind::projection(
                    "transform validity lane length mismatch",
                )
                .into());
            },
        };
        // SAFETY: DOC-LANE. The callers validated equal X/Y/Z lengths; T is
        // absent, a single broadcast slot, or the same length. All lanes and
        // out-parameters are disjoint exclusive borrows. The optional bool
        // lane is one byte per sample; native code writes only 0 or 1.
        // The PJ is exclusively borrowed on this thread. Observer state lives
        // through this synchronous call, which removes it before returning.
        let processed = unsafe {
            proj_sys::gometry_proj_trans_batch(
                self.transform.as_ptr(),
                direction.to_proj(),
                x.len(),
                x.as_mut_ptr(),
                y.as_mut_ptr(),
                z.map_or(ptr::null_mut(), <[f64]>::as_mut_ptr),
                t.map_or(ptr::null_mut(), <[f64]>::as_mut_ptr),
                nt,
                validity,
                &raw mut error,
                &raw mut selected,
                observer,
                data,
            )
        };
        if let Some(trace) = trace {
            trace.record_selection(selected);
        }
        if let Some(message) = self.context.take_diagnostic() {
            execution.record_diagnostic(message);
        }
        if processed == x.len() {
            Ok(())
        } else {
            Err(TransformFailure {
                error: map_proj_transform_error(error),
                coordinate: (processed < x.len()).then_some(processed),
            })
        }
    }

    pub(crate) fn operation_info_at(
        &self,
        source: String,
        target: String,
        options: &TransformOptions,
        x: f64,
        y: f64,
        z: Option<f64>,
        t: Option<f64>,
        execution: &TransformExecution,
    ) -> Result<OperationInfo> {
        let mut x_lane = [x];
        let mut y_lane = [y];
        let mut z_lane = z.map(|z| [z]);
        let mut t_lane = t.or(options.source_epoch).map(|t| [t]);
        if t_lane.is_none() {
            self.require_epoch_lane()?;
        }
        let mut trace = ProjectionTrace::default();
        self.transform_lanes_indexed(
            &mut x_lane,
            &mut y_lane,
            z_lane.as_mut().map(<[f64; 1]>::as_mut_slice),
            t_lane.as_mut().map(<[f64; 1]>::as_mut_slice),
            ProjDirection::Forward,
            execution,
            Some(&mut trace),
        )
        .map_err(|failure| failure.error)?;
        // A fixed operation is already normalized. Cloning and normalizing it
        // again can lose the endpoint-specific phase of an angular no-op.
        let selected = trace.selected_candidate().and_then(|_| {
            // SAFETY: DOC-H. The live transform just selected an alternative.
            // The returned PJ is uniquely owned or null.
            unsafe {
                OwnedPj::try_from_owned(proj_sys::proj_trans_get_last_used_operation(
                    self.transform.as_ptr(),
                ))
            }
        });
        let info = if let Some(operation) = selected {
            // SAFETY: DOC-H. Typed context + owned operation. The normalized
            // result is uniquely owned or null.
            let normalized = unsafe {
                OwnedPj::try_from_owned(proj_sys::proj_normalize_for_visualization(
                    self.context.as_ptr(),
                    operation.as_ptr(),
                ))
            };
            operation_info_from_pj(
                &self.context,
                normalized.as_ref().unwrap_or(&operation),
                source,
                target,
                options,
            )
        } else {
            self.operation_info(source, target, options)
        };
        execution.record_operation(info.clone());
        Ok(info)
    }

    pub(crate) fn operation_info(
        &self,
        source: String,
        target: String,
        options: &TransformOptions,
    ) -> OperationInfo {
        operation_info_from_pj(&self.context, &self.transform, source, target, options)
    }

    pub(crate) fn roundtrip_errors(
        &self,
        direction: ProjDirection,
        iterations: i32,
        x: &[f64],
        y: &[f64],
        z: Option<&[f64]>,
        t: Option<&[f64]>,
        source_epoch: Option<f64>,
        execution: &TransformExecution,
    ) -> Result<Vec<f64>> {
        let mut roundtrip_x = x.to_vec();
        let mut roundtrip_y = y.to_vec();
        let mut roundtrip_z = z.map(<[f64]>::to_vec);
        let mut roundtrip_t = t.map(<[f64]>::to_vec);
        let mut epoch = source_epoch.map(|value| [value]);
        for _ in 0..iterations {
            // Out and back through the optional-lane kernel; absent z/t lanes
            // pass straight through as null PROJ lanes.
            for leg in [direction, direction.reversed()] {
                self.transform_lanes(
                    &mut roundtrip_x,
                    &mut roundtrip_y,
                    roundtrip_z.as_deref_mut(),
                    roundtrip_t
                        .as_deref_mut()
                        .or_else(|| epoch.as_mut().map(<[f64; 1]>::as_mut_slice)),
                    leg,
                    execution,
                )?;
            }
        }
        Ok(super::operations::roundtrip_error_distances(
            &roundtrip_x,
            &roundtrip_y,
            x,
            y,
            z,
            t,
            roundtrip_z.as_deref(),
            roundtrip_t.as_deref(),
        ))
    }
}

fn validate_lane_lengths(
    x: &[f64],
    y: &[f64],
    z: Option<&[f64]>,
    t: Option<&[f64]>,
) -> std::result::Result<(), TransformFailure> {
    if x.len() != y.len() {
        return Err(TransformFailure::from(GeometryErrorKind::projection(
            "transform lane length mismatch",
        )));
    }
    if z.is_some_and(|z| z.len() != x.len()) {
        return Err(TransformFailure::from(GeometryErrorKind::projection(
            "transform z lane length mismatch",
        )));
    }
    // A length-1 time lane is a valid PROJ broadcast constant: PROJ reads
    // (and writes) only its single element, never advancing the pointer.
    if t.is_some_and(|t| t.len() != x.len() && t.len() != 1) {
        return Err(TransformFailure::from(GeometryErrorKind::projection(
            "transform t lane length mismatch",
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;

    const SPHERICAL_TM_RADIUS: f64 = 6_371_007.0;
    const SPHERICAL_TM_DEFINITION: &str = "+proj=tmerc +R=6371007 +lon_0=0 +lat_0=0.05 +k=1";

    fn spherical_tm_pipeline(state: &RuntimeState) -> ProjPipeline {
        ProjPipeline::from_definition_with_state(SPHERICAL_TM_DEFINITION, state)
            .expect("spherical transverse Mercator pipeline")
    }

    fn transform_xy(
        pipeline: &ProjPipeline,
        x: &mut [f64],
        y: &mut [f64],
        direction: ProjDirection,
    ) {
        pipeline
            .transform_lanes(x, y, None, None, direction, &TransformExecution::default())
            .expect("spherical transverse Mercator transform");
    }

    fn spherical_tm_scale(pipeline: &ProjPipeline, longitude: f64, latitude: f64) -> f64 {
        // SAFETY: The live projection is owned by `pipeline` on this test
        // thread; the coordinate is passed by value and PROJ retains no pointer.
        let factors = unsafe {
            proj_sys::proj_factors(
                pipeline.transform.as_ptr(),
                proj_sys::proj_coord(longitude, latitude, 0.0, 0.0),
            )
        };
        factors.meridional_scale.max(factors.parallel_scale)
    }

    fn spherical_witness_position(parameter: f64) -> (f64, f64) {
        let longitude =
            -0.003_894_176_784_489_192_4 + parameter * (2.0 * 0.003_894_176_784_489_192_4);
        let latitude = -0.002_248_304_014_796_826 + parameter * (2.0 * 0.002_248_304_014_796_826);
        (longitude.to_radians(), latitude.to_radians())
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn operation_info_at_rejects_nonfinite_optional_output() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let pipeline = ProjPipeline::from_definition_with_state(
            "+proj=pipeline +step +proj=affine +s33=1e308",
            &state,
        )
        .unwrap();
        let execution = TransformExecution::default();

        let result = pipeline.operation_info_at(
            "source".to_owned(),
            "target".to_owned(),
            &TransformOptions::default(),
            1.0,
            2.0,
            Some(10.0),
            None,
            &execution,
        );

        assert!(matches!(
            result,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::Geometry(
                        GeometryErrorKind::Projection(_)
                            | GeometryErrorKind::ProjectionDomain(_),
                    )
            )
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn transform_lanes_indexed_rejects_mismatches_and_accepts_singleton_time() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let pipeline = ProjPipeline::from_definition_with_state(
            "+proj=pipeline +step +proj=affine +xoff=1 +yoff=2",
            &state,
        )
        .unwrap();
        let execution = TransformExecution::default();

        let mut empty_x = [];
        let mut one_y = [0.0];
        let xy_mismatch = pipeline
            .transform_lanes_indexed(
                &mut empty_x,
                &mut one_y,
                None,
                None,
                ProjDirection::Forward,
                &execution,
                None,
            )
            .unwrap_err();
        assert!(
            xy_mismatch
                .error
                .to_string()
                .contains("transform lane length mismatch")
        );

        let mut empty_x = [];
        let mut empty_y = [];
        let mut one_z = [0.0];
        let z_mismatch = pipeline
            .transform_lanes_indexed(
                &mut empty_x,
                &mut empty_y,
                Some(&mut one_z),
                None,
                ProjDirection::Forward,
                &execution,
                None,
            )
            .unwrap_err();
        assert!(
            z_mismatch
                .error
                .to_string()
                .contains("transform z lane length mismatch")
        );

        let mut empty_x = [];
        let mut empty_y = [];
        let mut two_t = [2020.0, 2021.0];
        let t_mismatch = pipeline
            .transform_lanes_indexed(
                &mut empty_x,
                &mut empty_y,
                None,
                Some(&mut two_t),
                ProjDirection::Forward,
                &execution,
                None,
            )
            .unwrap_err();
        assert!(
            t_mismatch
                .error
                .to_string()
                .contains("transform t lane length mismatch")
        );

        let mut x = [0.0, 1.0];
        let mut y = [0.0, 1.0];
        let mut singleton_t = [2020.0];
        pipeline
            .transform_lanes_indexed(
                &mut x,
                &mut y,
                None,
                Some(&mut singleton_t),
                ProjDirection::Forward,
                &execution,
                None,
            )
            .unwrap();
        assert_eq!(x, [1.0, 2.0]);
        assert_eq!(y, [2.0, 3.0]);
        assert_eq!(singleton_t, [2020.0]);
    }

    #[rstest::rstest]
    #[case::half_width_1_0e_5(1.0e-5)]
    #[case::half_width_1_0e_9(1.0e-9)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_tmerc_forward_scales_through_the_equatorial_acos_band(#[case] half_width: f64) {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let pipeline = spherical_tm_pipeline(&state);
        let center = 0.500_134_258_785_931_5;

        let start = spherical_witness_position(center - half_width);
        let end = spherical_witness_position(center + half_width);
        let middle = spherical_witness_position(center);
        let delta_longitude = end.0 - start.0;
        let delta_latitude = end.1 - start.1;
        let middle_latitude = f64::midpoint(start.1, end.1);
        let source_length =
            SPHERICAL_TM_RADIUS * (delta_longitude * middle_latitude.cos()).hypot(delta_latitude);
        let local_scale = [start, middle, end]
            .into_iter()
            .map(|(longitude, latitude)| spherical_tm_scale(&pipeline, longitude, latitude))
            .fold(0.0_f64, f64::max);

        let mut x = [start.0, end.0];
        let mut y = [start.1, end.1];
        transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Forward);
        let [x0, x1] = x;
        let [y0, y1] = y;
        let image_separation = (x1 - x0).hypot(y1 - y0);

        assert!(
            image_separation <= 2.0 * source_length * local_scale,
            "half-width={half_width:e}, source={source_length:e} m, \
             image={image_separation:e} m, local scale={local_scale:e}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_tmerc_zero_latitude_backside_is_positive_pi() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let pipeline = spherical_tm_pipeline(&state);
        let mut x = [2.0, -2.0, 2.0, -2.0];
        let mut y = [0.0, 0.0, -0.0, -0.0];
        transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Forward);

        let expected = SPHERICAL_TM_RADIUS * (std::f64::consts::PI - 0.05_f64.to_radians());
        assert_eq!(y, [expected; 4]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_tmerc_inverse_scales_near_the_pole_and_roundtrips() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let pipeline = spherical_tm_pipeline(&state);
        let latitude_of_origin = 0.05_f64.to_radians();

        for interval_length in [0.02, 2.0e-6] {
            let center_northing =
                SPHERICAL_TM_RADIUS * (std::f64::consts::FRAC_PI_2 - 5.0e-9 - latitude_of_origin);
            let expected_y = [
                center_northing - interval_length * 0.5,
                center_northing + interval_length * 0.5,
            ];
            let mut x = [0.0, 0.0];
            let mut y = expected_y;
            transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Inverse);

            let [longitude0, longitude1] = x;
            let [latitude0, latitude1] = y;
            let mean_latitude = f64::midpoint(latitude0, latitude1);
            let image_separation = SPHERICAL_TM_RADIUS
                * ((longitude1 - longitude0) * mean_latitude.cos()).hypot(latitude1 - latitude0);
            assert!(
                image_separation >= interval_length * 0.5,
                "interval={interval_length:e} m, inverse image={image_separation:e} m"
            );

            transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Forward);
            let [x0, x1] = x;
            assert!(
                x0.abs() <= 1.0e-6 && x1.abs() <= 1.0e-6,
                "inverse/forward easting errors: {x0:e}, {x1:e}"
            );
            for (actual, expected) in y.into_iter().zip(expected_y) {
                assert!(
                    (actual - expected).abs() <= 1.0e-6,
                    "inverse/forward northing error: actual={actual:e}, expected={expected:e}"
                );
            }
        }

        let latitudes = [
            -std::f64::consts::FRAC_PI_2,
            -std::f64::consts::FRAC_PI_2 + 1.0e-8,
            -1.05e-8,
            -0.0,
            0.0,
            1.05e-8,
            std::f64::consts::FRAC_PI_2 - 1.0e-8,
            std::f64::consts::FRAC_PI_2,
        ];
        let longitudes = [-2.0, -0.2, 0.0, 0.2, 2.0];
        let mut x = Vec::with_capacity(latitudes.len() * longitudes.len());
        let mut y = Vec::with_capacity(latitudes.len() * longitudes.len());
        for latitude in latitudes {
            for longitude in longitudes {
                x.push(longitude);
                y.push(latitude);
            }
        }
        transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Forward);
        let expected_x = x.clone();
        let expected_y = y.clone();
        transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Inverse);
        transform_xy(&pipeline, &mut x, &mut y, ProjDirection::Forward);

        for ((actual_x, expected_x), (actual_y, expected_y)) in x
            .into_iter()
            .zip(expected_x)
            .zip(y.into_iter().zip(expected_y))
        {
            assert!(
                (actual_x - expected_x).abs() <= 1.0e-6 && (actual_y - expected_y).abs() <= 1.0e-6,
                "forward/inverse/forward error: ({actual_x:e}, {actual_y:e}) \
                 vs ({expected_x:e}, {expected_y:e})"
            );
        }
    }
}
