//! The public `TransformPlan` handle (`impl TransformPlan`).
//!
//! Wraps a cached pipeline for repeated coordinate transforms; reaches the FFI
//! pipeline engine and helpers in the parent `crs` module via `use super::*`.

use std::sync::Arc;

use smol_str::SmolStr;

#[cfg(test)]
use crate::crs::frame::crs_arc_static;
use crate::crs::frame::{GeometryTransformFrame, epochs_equal};
#[cfg(test)]
use crate::crs::runtime_state_snapshot;
use crate::crs::transform::{
    BoundsInterpretation, BoundsSamplePlan, GeometryOrdinatePolicy, TransformOutputPlan,
    TransformedBounds3d, identity_bounds_2d, identity_bounds_3d, transform_geometry_lanes_indexed,
    transform_in_core_xy_with_domains, transform_in_core_xy_with_domains_indexed,
    transform_in_core_xy_with_domains_indexed_for_shape, transform_proj_shapes_indexed,
};
use crate::crs::{
    InCoreTransform, ProjDirection, ProjPipeline, RuntimeState, Shape, TransformExecution,
    TransformFailure, TransformOptions, begin_transform_observation, coordinate_identity_crs,
    ensure_geographic_domain_in_frame, ensure_geographic_lonlat_in_frame,
    ensure_geographic_row_in_frame, record_transform_engine, transform_in_core_xy_batch,
    try_in_core_transform_with_state, validate_coordinate_lanes, with_proj_pipeline_at,
    with_proj_pipeline_indexed_at,
};
use crate::error::{ErrorKind, Result};
use crate::geographic::GeographicFrame;
use crate::geometry::GeometryErrorKind;
use crate::geometry::storage::{ArrayRows, ShapeRow};

mod request;
#[cfg(test)]
pub(crate) use request::GridRevision;
pub(crate) use request::{
    DispatcherFallback, GridActivation, GridInterpolation, GridInverseRule, GridLookupFrame,
    GridPhase, GridPhaseState, GridSupportStatus, GridTimeRule, GridView, InspectionOutcome,
    NativeGridNode, NativeGridSupport, NativeInvocationContext, NativeStage, NativeSurfaceKernel,
    ObservedTransformExecution, SelectionPolicyReceipt, StageEvent, StageFamily, StageFrame,
    StageKernel, TransformRequest, UnitKernel,
};

impl TransformPlan {
    /// Candidate images of a source box under this plan's fixed executor.
    ///
    /// Unknown or coarsely undefined boxes return `None` and must retain their
    /// candidates. This does not admit a continuum domain, select another
    /// operation or execute an adaptive pipeline outside its held request.
    pub(crate) fn candidate_forward_bounds(
        &self,
        bounds: crate::geometry::Bounds,
    ) -> Option<Vec<crate::geometry::Bounds>> {
        match &self.operation {
            TransformOperation::InCore(operation) => operation.candidate_forward_bounds(bounds),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => None,
        }
    }

    /// Lend the actual prepared local operation without resolving another CRS map.
    pub(in crate::crs) const fn in_core_operation(&self) -> Option<&InCoreTransform> {
        match &self.operation {
            TransformOperation::InCore(operation) => Some(operation),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => None,
        }
    }

    /// Reuse the prepared operation and runtime with invocation-local diagnostics.
    ///
    /// This does not parse CRS definitions, select a new runtime snapshot or
    /// construct a native context. Execution reattaches the same operation key
    /// through the ordinary thread-bound pipeline cache.
    pub(crate) fn for_invocation(&self) -> Self {
        let operation = match &self.operation {
            TransformOperation::Identity { source_domain } => TransformOperation::Identity {
                source_domain: *source_domain,
            },
            TransformOperation::InCore(operation) => TransformOperation::InCore(*operation),
            TransformOperation::Proj {
                source,
                target,
                options,
            } => TransformOperation::Proj {
                source: source.clone(),
                target: target.clone(),
                options: options.clone(),
            },
        };
        Self {
            operation,
            state: Arc::clone(&self.state),
            execution: self.execution.for_invocation(),
            options: self.options.clone(),
            source_domain: self.source_domain,
            target_domain: self.target_domain,
            geometry_frame: self.geometry_frame.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn new(source: &str, target: &str) -> Result<Self> {
        Self::new_with_options(source, target, TransformOptions::default())
    }

    #[cfg(test)]
    pub(crate) fn new_with_options(
        source: &str,
        target: &str,
        options: TransformOptions,
    ) -> Result<Self> {
        Self::new_with_options_at(source, target, options, runtime_state_snapshot()?)
    }

    pub(crate) fn new_with_options_at(
        source: &str,
        target: &str,
        options: TransformOptions,
        state: Arc<RuntimeState>,
    ) -> Result<Self> {
        options.validate()?;
        let plan_options = options.clone();
        let source_info = crate::crs::info_with_state(source, &state)?;
        let target_info = crate::crs::info_with_state(target, &state)?;
        let source_domain = source_info.geographic_frame();
        let target_domain = target_info.geographic_frame();
        // A motion between unequal coordinate epochs is a real PROJ
        // operation, even when the CRS labels are otherwise identical.  Do
        // not let the same-CRS identity shortcut erase that time-dependent
        // transformation.
        let operation = if coordinate_identity_crs(source, target)
            && options.source_epoch == options.target_epoch
        {
            // Same-CRS identity still validates geographic domain (same class
            // as geodesic equality shortcuts) — never a silent pass for
            // out-of-domain latitudes.
            TransformOperation::Identity { source_domain }
        } else if let Some(transform) =
            try_in_core_transform_with_state(source, target, &options, &state)
        {
            TransformOperation::InCore(transform)
        } else {
            TransformOperation::Proj {
                source: source_info.definition.clone(),
                target: target_info.definition.clone(),
                options,
            }
        };
        begin_transform_observation();
        Ok(Self {
            operation,
            state,
            execution: TransformExecution::default(),
            options: plan_options,
            source_domain,
            target_domain,
            geometry_frame: None,
        })
    }

    pub(crate) fn from_geometry_frame(frame: GeometryTransformFrame) -> Result<Self> {
        let mut operation_options = frame.options.clone();
        if operation_options.target_epoch.is_none()
            && coordinate_identity_crs(frame.source.as_str(), frame.target.as_str())
        {
            // An absent output epoch requests no temporal motion. Bind the
            // same epoch only for choosing the coordinate identity; retain
            // the actual source and target metadata on the returned plan.
            operation_options.target_epoch = operation_options.source_epoch;
        }
        let mut plan = Self::new_with_options_at(
            frame.source.as_str(),
            frame.target.as_str(),
            operation_options,
            Arc::clone(&frame.state),
        )?;
        plan.options = frame.options.clone();
        if let (Some(source_epoch), Some(target_epoch)) =
            (frame.options.source_epoch, frame.options.target_epoch)
            && !epochs_equal(source_epoch, target_epoch)
        {
            plan.execution = TransformExecution::with_point_motion(source_epoch, target_epoch);
        }
        plan.geometry_frame = Some(frame);
        Ok(plan)
    }

    pub(crate) fn execution(&self) -> TransformExecution {
        self.execution.clone()
    }

    /// Runtime snapshot governing both operation execution and its consumers.
    pub(crate) const fn runtime_state(&self) -> &Arc<RuntimeState> {
        &self.state
    }

    pub(crate) const fn is_identity(&self) -> bool {
        matches!(self.operation, TransformOperation::Identity { .. })
    }

    /// Whether execution is the fixed direct WGS84/Web-Mercator kernel.
    ///
    /// Adaptive PROJ operations and composed kernels do not inherit this source
    /// seam merely because their endpoint CRS labels resemble the fixed case.
    pub(crate) const fn is_raw_web_mercator_forward(&self) -> bool {
        match self.operation {
            TransformOperation::InCore(operation) => operation.is_raw_web_mercator_forward(),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => false,
        }
    }

    /// Known singular pole of the fixed forward polar projection, if selected.
    pub(crate) const fn planar_map_excluded_pole(&self) -> Option<crate::geographic::GeodeticPole> {
        match self.operation {
            TransformOperation::InCore(operation) => operation.planar_map_excluded_pole(),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => None,
        }
    }

    /// Excluded geodetic point of the selected fixed azimuthal forward kernel.
    pub(crate) fn planar_map_excluded_point(&self) -> Option<(f64, f64)> {
        match self.operation {
            TransformOperation::InCore(operation) => operation.planar_map_excluded_point(),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => None,
        }
    }

    /// Actual fixed polar-inverse image reference and native source pole origin.
    pub(crate) fn polar_inverse_reference(
        &self,
    ) -> Option<(crate::geographic::GeodeticPole, [f64; 2])> {
        match self.operation {
            TransformOperation::InCore(operation) => operation.polar_inverse_reference(),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => None,
        }
    }

    /// Native quarter-turn travel of the selected fixed Mercator inverse.
    pub(crate) fn mercator_inverse_longitude_step(&self) -> Option<f64> {
        match self.operation {
            TransformOperation::InCore(operation) => operation.mercator_inverse_longitude_step(),
            TransformOperation::Identity { .. } | TransformOperation::Proj { .. } => None,
        }
    }

    pub(crate) const fn is_in_core(&self) -> bool {
        matches!(
            self.operation,
            TransformOperation::Identity { .. } | TransformOperation::InCore(_)
        )
    }

    /// Keep declared horizontal and vertical coordinate semantics together.
    fn geometry_ordinate_policy(&self) -> Result<GeometryOrdinatePolicy> {
        let Some(frame) = &self.geometry_frame else {
            return Ok(GeometryOrdinatePolicy::Physical);
        };
        if has_two_spatial_axes_at(frame.source.as_str(), &frame.state)? {
            return Ok(GeometryOrdinatePolicy::Carry);
        }
        if geometry_has_separate_vertical_at(frame.source.as_str(), &frame.state)?
            && !geometry_is_geocentric_at(frame.target.as_str(), &frame.state)?
        {
            return Ok(GeometryOrdinatePolicy::SeparateVertical);
        }
        Ok(GeometryOrdinatePolicy::Physical)
    }

    pub(crate) const fn source_geographic_frame(
        &self,
    ) -> Option<crate::geographic::GeographicFrame> {
        self.source_domain
    }

    /// Geographic coordinates of the complete target, including identity maps.
    pub(crate) const fn target_geographic_frame(&self) -> Option<GeographicFrame> {
        self.target_domain
    }

    /// Original source CRS retained for geometry execution and ordinate metrics.
    pub(crate) fn geometry_source_crs(&self) -> Option<&str> {
        self.geometry_frame
            .as_ref()
            .map(|frame| frame.source.as_str())
    }

    /// Whether execution moves between two explicitly declared coordinate epochs.
    ///
    /// Clearing output epoch metadata alone does not request a second epoch.
    pub(crate) fn geometry_epoch_changes(&self) -> bool {
        self.options
            .source_epoch
            .zip(self.options.target_epoch)
            .is_some_and(|(source, target)| !epochs_equal(source, target))
    }

    const fn default_proj_source_frame(&self) -> Option<crate::geographic::GeographicFrame> {
        if self.options.force_over && self.geometry_frame.is_none() {
            None
        } else {
            self.source_geographic_frame()
        }
    }

    pub(crate) const fn computed_geographic_frame(
        &self,
    ) -> Option<crate::geographic::GeographicFrame> {
        if self.is_identity() || self.options.force_over {
            return None;
        }
        self.target_domain
    }

    const fn identity_geographic_frame(&self) -> Option<crate::geographic::GeographicFrame> {
        match &self.operation {
            TransformOperation::Identity {
                source_domain: Some(frame),
            } => Some(*frame),
            TransformOperation::Identity {
                source_domain: None,
            }
            | TransformOperation::InCore(_)
            | TransformOperation::Proj { .. } => None,
        }
    }

    /// Admit a source geometry for an identity `to_space` result without
    /// materializing or executing another transform.
    #[cfg(test)]
    pub(crate) fn admit_identity_shape(&self, shape: &Shape) -> Result<()> {
        self.admit_identity_shape_at(0, shape)
            .map_err(|failure| failure.error)
    }

    pub(crate) fn admit_identity_shape_at(
        &self,
        row: usize,
        shape: &Shape,
    ) -> std::result::Result<(), TransformFailure> {
        if let Some(frame) = self.identity_geographic_frame() {
            ensure_geographic_domain_in_frame(frame, shape)
                .map_err(|error| TransformFailure::at(error, row))?;
        }
        Ok(())
    }

    pub(crate) fn admit_identity_row_at(
        &self,
        row: usize,
        shape: ShapeRow<'_>,
    ) -> std::result::Result<(), TransformFailure> {
        if let Some(frame) = self.identity_geographic_frame() {
            ensure_geographic_row_in_frame(frame, shape)
                .map_err(|error| TransformFailure::at(error, row))?;
        }
        Ok(())
    }

    /// Execute coordinate-identity admission over borrowed canonical rows.
    ///
    /// Missing rows are skipped without copying packed columns. Identity
    /// admission validates coordinates without invoking a transform engine.
    /// Target-model admission is a separate owner;
    /// callers compare its earlier prefix errors with this first source error.
    pub(crate) fn admit_identity_rows(
        &self,
        rows: &ArrayRows,
    ) -> std::result::Result<(), TransformFailure> {
        debug_assert!(self.is_identity());
        self.begin_execution();
        rows.logical_rows().try_for_each(|row| match row {
            crate::geometry::storage::LogicalRow::Missing { .. } => Ok(()),
            crate::geometry::storage::LogicalRow::Present { logical, row } => {
                self.admit_identity_row_at(logical, row)
            },
        })
    }

    fn begin_execution(&self) {
        begin_transform_observation();
    }

    fn finish_execution<T, E>(&self, result: Result<T, E>, executed: bool) -> Result<T, E> {
        if executed && result.is_ok() && matches!(self.operation, TransformOperation::InCore(_)) {
            record_transform_engine(true);
        }
        result
    }

    pub(crate) fn transform_shape(&self, shape: &Shape) -> Result<Shape> {
        Ok(self
            .transform_shapes(&[shape])?
            .into_iter()
            .next()
            .expect("single-shape transform returns one shape"))
    }

    /// Transform a batch of geometries. Takes `&[&Shape]` (a cheap pointer
    /// slice) so callers — notably array `to_space` over `Arc<ShapeData>`
    /// elements — need not deep-clone their inputs into an owned
    /// `Vec<Shape>`.
    pub(crate) fn transform_shapes(&self, shapes: &[&Shape]) -> Result<Vec<Shape>> {
        self.transform_shapes_indexed(shapes)
            .map_err(|failure| failure.error)
    }

    pub(crate) fn transform_shapes_indexed(
        &self,
        shapes: &[&Shape],
    ) -> std::result::Result<Vec<Shape>, TransformFailure> {
        self.begin_execution();
        let result: std::result::Result<Vec<Shape>, TransformFailure> = match &self.operation {
            TransformOperation::Identity { .. } => {
                for (index, shape) in shapes.iter().enumerate() {
                    self.admit_identity_shape_at(index, shape)?;
                }
                Ok(shapes.iter().map(|shape| (**shape).clone()).collect())
            },
            TransformOperation::InCore(operation) => {
                let mut output = TransformOutputPlan::try_new(shapes)?;
                output.execute_indexed(|x, y, _| {
                    transform_in_core_xy_with_domains_indexed(
                        operation,
                        self.source_domain,
                        self.target_domain,
                        x,
                        y,
                    )
                })?;
                Ok(output.finish(shapes)?)
            },
            TransformOperation::Proj {
                source,
                target,
                options,
            } => with_proj_pipeline_indexed_at(
                source,
                target,
                options,
                &self.state,
                &self.execution,
                |transformer| {
                    transform_proj_shapes_indexed(
                        transformer,
                        shapes,
                        options.source_epoch,
                        self.default_proj_source_frame(),
                        || self.geometry_ordinate_policy(),
                        &self.execution,
                    )
                },
            ),
        };
        self.finish_execution(result, !shapes.is_empty())
    }

    pub(crate) fn transform_coordinates(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
    ) -> Result<()> {
        self.transform_coordinates_indexed(x, y, zt)
            .map_err(|failure| failure.error)
    }

    pub(crate) fn transform_coordinates_indexed(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
    ) -> std::result::Result<(), TransformFailure> {
        self.transform_coordinates_indexed_mode(x, y, zt, false, None, None)
    }

    #[cfg(test)]
    pub(crate) fn transform_coordinates_indexed_for_shape(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
    ) -> std::result::Result<(), TransformFailure> {
        self.transform_coordinates_indexed_mode(x, y, zt, true, None, None)
    }

    pub(super) fn transform_coordinates_indexed_mode(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
        keep_target_chart: bool,
        trace: Option<&mut crate::crs::ProjectionTrace>,
        mut valid: Option<&mut [bool]>,
    ) -> std::result::Result<(), TransformFailure> {
        self.begin_execution();
        match &zt {
            crate::Zt::None => validate_coordinate_lanes(x, y, crate::Zt::None)?,
            crate::Zt::Z(z) => validate_coordinate_lanes(x, y, crate::Zt::Z(&**z))?,
            crate::Zt::T(t) => validate_coordinate_lanes(x, y, crate::Zt::T(&**t))?,
            crate::Zt::Zt { z, t } => {
                validate_coordinate_lanes(x, y, crate::Zt::Zt { z: &**z, t: &**t })?;
            },
        }
        if valid.as_ref().is_some_and(|flags| flags.len() != x.len()) {
            return Err(
                GeometryErrorKind::projection("transform validity lane length mismatch").into(),
            );
        }
        let result = match &self.operation {
            TransformOperation::Identity { .. } => {
                if let Some(valid) = valid {
                    valid.fill(true);
                }
                if let Some(frame) = self.identity_geographic_frame() {
                    for (index, (&lon, &lat)) in x.iter().zip(y.iter()).enumerate() {
                        ensure_geographic_lonlat_in_frame(frame, lon, lat)
                            .map_err(|error| TransformFailure::at(error, index))?;
                    }
                }
                Ok(())
            },
            TransformOperation::InCore(operation) => {
                // Lane-direct: the planar formulas never touch Z/T, and the
                // slices were already boundary-validated finite — transform
                // XY in place, leave the other lanes untouched. The operation
                // variant is resolved once per batch via `transform_in_core_xy_batch`.
                let transform = if keep_target_chart {
                    transform_in_core_xy_with_domains_indexed_for_shape
                } else {
                    transform_in_core_xy_with_domains_indexed
                };
                if let Some(valid) = valid {
                    let (z, t) = super::transform::split_lanes(zt);
                    // Each in-core kernel stops at its first failed pair.
                    // Resume at the following input, never retry a prefix that
                    // was already changed in place. Frame conversion runs on
                    // the admitted samples only, once per lane.
                    super::transform::transform_masked_in_core(
                        operation,
                        self.source_domain,
                        self.target_domain,
                        x,
                        y,
                        z,
                        t,
                        valid,
                    )
                } else {
                    transform(operation, self.source_domain, self.target_domain, x, y)
                }
            },
            TransformOperation::Proj {
                source,
                target,
                options,
            } => {
                let source_frame = self.default_proj_source_frame();
                let has_z = matches!(&zt, crate::Zt::Z(_) | crate::Zt::Zt { .. });
                let policy = if has_z {
                    self.geometry_ordinate_policy()
                        .map_err(TransformFailure::from)?
                } else {
                    GeometryOrdinatePolicy::Physical
                };
                with_proj_pipeline_indexed_at(
                    source,
                    target,
                    options,
                    &self.state,
                    &self.execution,
                    |transformer| {
                        let (z, time) = super::transform::split_lanes(zt);
                        // An explicit time lane wins; otherwise PROJ broadcasts
                        // the source epoch from one stack value.
                        let mut source_time = options.source_epoch.map(|epoch| [epoch]);
                        let time =
                            time.or_else(|| source_time.as_mut().map(<[f64; 1]>::as_mut_slice));
                        if time.is_none() {
                            transformer
                                .require_epoch_lane()
                                .map_err(TransformFailure::from)?;
                        }
                        if let Some(valid) = valid.as_deref_mut() {
                            // Only independent raw samples may leave gaps. They
                            // never use geometry-specific height or curve logic.
                            return transformer.transform_samples_indexed(
                                source_frame,
                                x,
                                y,
                                z,
                                time,
                                ProjDirection::Forward,
                                &self.execution,
                                trace,
                                Some(valid),
                            );
                        }
                        transform_geometry_lanes_indexed(
                            transformer,
                            source_frame,
                            x,
                            y,
                            z,
                            time,
                            policy,
                            &self.execution,
                            trace,
                        )
                    },
                )?;
                if !keep_target_chart && let Some(frame) = self.computed_geographic_frame() {
                    frame
                        .canonicalize_computed_longitude_lanes_indexed(x, y, valid.as_deref())
                        .map_err(|(index, error)| {
                            TransformFailure::at(
                                crate::crs::CrsError::invalid(error.to_string()),
                                index,
                            )
                        })?;
                }
                Ok(())
            },
        };
        self.finish_execution(result, !x.is_empty())
    }

    pub(crate) fn transform_bounds(
        &self,
        bounds: (f64, f64, f64, f64),
        densify: u32,
    ) -> Result<(f64, f64, f64, f64)> {
        self.begin_execution();
        let interpretation = BoundsInterpretation::from_force_over(self.options.force_over);
        let result = if self.is_identity() {
            identity_bounds_2d(bounds, self.target_domain, interpretation)
        } else {
            let mut samples = BoundsSamplePlan::new_2d(
                bounds,
                densify,
                interpretation,
                self.source_domain,
                self.target_domain,
                self.options.source_epoch,
            )?;
            self.execute_bounds_samples(&mut samples)?;
            samples.finish_2d()
        };
        self.finish_execution(result, true)
    }

    pub(crate) fn transform_bounds_many(
        &self,
        rows: &[(f64, f64, f64, f64)],
        densify: u32,
    ) -> Result<Vec<(f64, f64, f64, f64)>> {
        self.begin_execution();
        let interpretation = BoundsInterpretation::from_force_over(self.options.force_over);
        let result = self.execute_bounds_many(rows, |bounds, executor| {
            if matches!(executor, BoundsExecutor::Identity) {
                return identity_bounds_2d(bounds, self.target_domain, interpretation);
            }
            let mut samples = BoundsSamplePlan::new_2d(
                bounds,
                densify,
                interpretation,
                self.source_domain,
                self.target_domain,
                self.options.source_epoch,
            )?;
            self.execute_bounds_with_executor(&mut samples, executor)?;
            samples.finish_2d()
        });
        self.finish_execution(result, !rows.is_empty())
    }

    pub(crate) fn transform_bounds_3d(
        &self,
        bounds: (f64, f64, f64, f64, f64, f64),
        densify: u32,
    ) -> Result<(f64, f64, f64, f64, f64, f64)> {
        self.begin_execution();
        let interpretation = BoundsInterpretation::from_force_over(self.options.force_over);
        let result = if self.is_identity() {
            identity_bounds_3d(bounds, self.target_domain, interpretation)
        } else {
            let mut samples = BoundsSamplePlan::new_3d(
                bounds,
                densify,
                interpretation,
                self.source_domain,
                self.target_domain,
                self.options.source_epoch,
            )?;
            self.execute_bounds_samples(&mut samples)?;
            samples.finish_3d()
        };
        self.finish_execution(result, true)
    }

    pub(crate) fn transform_bounds_3d_many(
        &self,
        rows: &[(f64, f64, f64, f64, f64, f64)],
        densify: u32,
    ) -> Result<Vec<TransformedBounds3d>> {
        self.begin_execution();
        let interpretation = BoundsInterpretation::from_force_over(self.options.force_over);
        let result = self.execute_bounds_many(rows, |bounds, executor| {
            if matches!(executor, BoundsExecutor::Identity) {
                return identity_bounds_3d(bounds, self.target_domain, interpretation);
            }
            let mut samples = BoundsSamplePlan::new_3d(
                bounds,
                densify,
                interpretation,
                self.source_domain,
                self.target_domain,
                self.options.source_epoch,
            )?;
            self.execute_bounds_with_executor(&mut samples, executor)?;
            samples.finish_3d()
        });
        self.finish_execution(result, !rows.is_empty())
    }

    fn execute_bounds_many<B: Copy, O: From<B>>(
        &self,
        rows: &[B],
        mut transform: impl FnMut(B, BoundsExecutor<'_>) -> Result<O>,
    ) -> Result<Vec<O>> {
        let mut output = Vec::with_capacity(rows.len());
        if rows.is_empty() {
            return Ok(output);
        }
        match &self.operation {
            TransformOperation::Identity { .. } => {
                if self.source_domain.is_some() {
                    for &bounds in rows {
                        output.push(transform(bounds, BoundsExecutor::Identity)?);
                    }
                } else {
                    output.extend(rows.iter().copied().map(Into::into));
                }
                Ok(output)
            },
            TransformOperation::InCore(operation) => {
                for &bounds in rows {
                    output.push(transform(bounds, BoundsExecutor::InCore(operation))?);
                }
                Ok(output)
            },
            TransformOperation::Proj {
                source,
                target,
                options,
            } => with_proj_pipeline_at(
                source,
                target,
                options,
                &self.state,
                &self.execution,
                |pipeline| {
                    if self.options.source_epoch.is_none() {
                        pipeline.require_epoch_lane()?;
                    }
                    for &bounds in rows {
                        output.push(transform(bounds, BoundsExecutor::Proj(pipeline))?);
                    }
                    Ok(output)
                },
            ),
        }
    }

    fn execute_bounds_samples(&self, samples: &mut BoundsSamplePlan) -> Result<()> {
        match &self.operation {
            TransformOperation::Identity { .. } => Ok(()),
            TransformOperation::InCore(operation) => {
                self.execute_bounds_with_executor(samples, BoundsExecutor::InCore(operation))
            },
            TransformOperation::Proj {
                source,
                target,
                options,
            } => with_proj_pipeline_at(
                source,
                target,
                options,
                &self.state,
                &self.execution,
                |transformer| {
                    if samples.epoch.is_none() {
                        transformer.require_epoch_lane()?;
                    }
                    self.execute_bounds_with_executor(samples, BoundsExecutor::Proj(transformer))
                },
            ),
        }
    }

    fn execute_bounds_with_executor(
        &self,
        samples: &mut BoundsSamplePlan,
        executor: BoundsExecutor<'_>,
    ) -> Result<()> {
        match executor {
            BoundsExecutor::Identity => Ok(()),
            BoundsExecutor::InCore(operation) => {
                executor.execute(samples, &self.execution)?;
                let reverse = operation.reversed();
                samples.include_target_poles(|x, y| {
                    let mut x = [x];
                    let mut y = [y];
                    let result = transform_in_core_xy_with_domains(
                        &reverse,
                        self.target_domain,
                        self.source_domain,
                        &mut x,
                        &mut y,
                    );
                    match result {
                        Ok(()) => Ok(Some((x[0], y[0]))),
                        Err(error) if in_core_pole_domain_miss(&error) => Ok(None),
                        Err(error) => Err(error),
                    }
                })
            },
            BoundsExecutor::Proj(transformer) => {
                executor.execute(samples, &self.execution)?;
                samples.include_target_poles(|x, y| {
                    let epoch = self.options.target_epoch.or(self.options.source_epoch);
                    transformer.transform_xy_probe(
                        x,
                        y,
                        epoch,
                        ProjDirection::Inverse,
                        &self.execution,
                    )
                })
            },
        }
    }
}

fn in_core_pole_domain_miss(error: &crate::error::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_),)
    )
}

#[derive(Clone, Copy)]
enum BoundsExecutor<'a> {
    Identity,
    InCore(&'a InCoreTransform),
    Proj(&'a ProjPipeline),
}

impl BoundsExecutor<'_> {
    fn execute(self, samples: &mut BoundsSamplePlan, execution: &TransformExecution) -> Result<()> {
        match self {
            Self::Identity => Ok(()),
            Self::InCore(operation) => {
                samples.enter_in_core()?;
                transform_in_core_xy_batch(operation, &mut samples.x, &mut samples.y)?;
                samples.leave_in_core()?;
                Ok(())
            },
            Self::Proj(pipeline) => pipeline.transform_lanes(
                &mut samples.x,
                &mut samples.y,
                samples.z.as_deref_mut(),
                samples.epoch.as_mut().map(<[f64; 1]>::as_mut_slice),
                ProjDirection::Forward,
                execution,
            ),
        }
    }
}

pub(crate) struct TransformPlan {
    operation: TransformOperation,
    state: Arc<RuntimeState>,
    execution: TransformExecution,
    options: TransformOptions,
    /// Angular coordinate admission, independent of the geometry's curve model.
    source_domain: Option<GeographicFrame>,
    target_domain: Option<GeographicFrame>,
    geometry_frame: Option<GeometryTransformFrame>,
}

/// Resolve whether a CRS has two spatial axes, excluding temporal axes.
fn has_two_spatial_axes_at(crs: &str, state: &RuntimeState) -> Result<bool> {
    Ok(geometry_spatial_axis_count_at(crs, state)? == 2)
}

/// Physical source-axis count for geometry coordinate-operation admission.
///
/// Bound and compound CRS traversal remains owned by the live PROJ object.
/// Temporal axes are not a physical height declaration.
pub(super) fn geometry_spatial_axis_count_at(crs: &str, state: &RuntimeState) -> Result<usize> {
    let info = crate::crs::info_with_state(crs, state)?;
    let visible_axes = info
        .axes
        .iter()
        .filter(|axis| !matches!(axis.direction.as_deref(), Some("future" | "past")))
        .count();
    if !info.is_bound() && (!info.is_compound() && !info.axes.is_empty() || visible_axes > 2) {
        return Ok(visible_axes);
    }
    let object = crate::crs::ProjObject::new_with_state(crs, state)?;
    object.spatial_axis_count(crs)
}

/// Whether stored target coordinates include a geocentric component.
///
/// Bound coordinates belong to the bound source, not its transformation target.
/// Compound child definitions retain their complete coordinate meaning.
pub(super) fn geometry_is_geocentric_at(crs: &str, state: &RuntimeState) -> Result<bool> {
    let info = crate::crs::info_with_state(crs, state)?;
    if info.is_geocentric() {
        return Ok(true);
    }
    let child_is_geocentric = |child: &crate::crs::AuthorityObjectInfo| match child.kind {
        "geocentric" => Ok(true),
        "bound" | "compound" => {
            geometry_is_geocentric_at(child.definition.as_deref().unwrap_or(&child.crs), state)
        },
        _ => Ok(false),
    };
    if info.is_bound() {
        let source = info.source_crs.as_ref().ok_or_else(|| {
            crate::crs::CrsError::invalid("bound target CRS has no source coordinate system")
        })?;
        return child_is_geocentric(source);
    }
    if info.is_compound() {
        for child in &info.sub_crs {
            if child_is_geocentric(child)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether the horizontal component declares a third geographic coordinate.
///
/// A separate vertical component does not make a two-dimensional horizontal CRS
/// height-dependent. Bound coordinates retain their source CRS interpretation.
pub(super) fn geometry_has_geographic_height_at(crs: &str, state: &RuntimeState) -> Result<bool> {
    let info = crate::crs::info_with_state(crs, state)?;
    if info.kind == "geographic_3d"
        || info
            .geodetic_crs
            .as_ref()
            .is_some_and(|base| base.kind == "geographic_3d")
    {
        return Ok(true);
    }
    if info.is_bound() {
        let source = info.source_crs.as_ref().ok_or_else(|| {
            crate::crs::CrsError::invalid("bound source CRS has no source coordinate system")
        })?;
        return geometry_has_geographic_height_at(
            source.definition.as_deref().unwrap_or(&source.crs),
            state,
        );
    }
    if info.is_compound() {
        for child in &info.sub_crs {
            if !matches!(child.kind, "vertical" | "temporal")
                && geometry_has_geographic_height_at(
                    child.definition.as_deref().unwrap_or(&child.crs),
                    state,
                )?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether a compound source has a separate vertical and two-axis horizontal CRS.
fn geometry_has_separate_vertical_at(crs: &str, state: &RuntimeState) -> Result<bool> {
    let info = crate::crs::info_with_state(crs, state)?;
    if info.is_bound() {
        let source = info.source_crs.as_ref().ok_or_else(|| {
            crate::crs::CrsError::invalid("bound source CRS has no source coordinate system")
        })?;
        return geometry_has_separate_vertical_at(
            source.definition.as_deref().unwrap_or(&source.crs),
            state,
        );
    }
    if !info.is_compound() {
        return Ok(false);
    }
    let mut vertical = false;
    let mut horizontal = false;
    for child in &info.sub_crs {
        match child.kind {
            "vertical" => vertical = true,
            "temporal" => {},
            _ => {
                horizontal |= geometry_spatial_axis_count_at(
                    child.definition.as_deref().unwrap_or(&child.crs),
                    state,
                )? == 2;
            },
        }
    }
    Ok(vertical && horizontal)
}

#[expect(
    clippy::large_enum_variant,
    reason = "the operation is an owned, immutable transform plan; boxing its hot in-core variant would add an allocation and indirection"
)]
pub(super) enum TransformOperation {
    /// Same source/target CRS. The source domain gates validation so
    /// identity never silently accepts out-of-domain geographic coordinates.
    Identity {
        source_domain: Option<GeographicFrame>,
    },
    InCore(InCoreTransform),
    Proj {
        source: SmolStr,
        target: SmolStr,
        options: TransformOptions,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::geometry::space::Space;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn raw_transform_plan_uses_the_admitted_proj_definitions() {
        let plan = TransformPlan::new(
            "+proj=longlat +datum=WGS84",
            "+proj=laea +lat_0=40 +lon_0=-100 +datum=WGS84 +units=m",
        )
        .unwrap();
        let mut x = [-100.0];
        let mut y = [40.0];
        plan.transform_coordinates(&mut x, &mut y, crate::Zt::None)
            .unwrap();
        assert_eq!((x, y), ([0.0], [0.0]));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spatial_axis_admission_follows_bound_and_compound_crs() {
        const BOUND: &str = "+proj=longlat +ellps=clrk80ign +pm=paris +towgs84=0,0,0 +type=crs";
        let state = runtime_state_snapshot().unwrap();
        for (definition, expected) in [
            ("EPSG:4326", true),
            ("EPSG:4979", false),
            ("EPSG:4978", false),
            ("EPSG:4326+3855", false),
            (BOUND, true),
        ] {
            assert_eq!(
                has_two_spatial_axes_at(definition, &state).unwrap(),
                expected,
                "{definition}"
            );
        }
        let source = crate::crs::info_with_state(BOUND, &state)
            .unwrap()
            .source_crs
            .clone()
            .expect("a bound CRS retains its source coordinate system");
        assert!(source.authority.is_none());
        assert!(!geometry_has_geographic_height_at(BOUND, &state).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn two_dimensional_geometry_transform_carries_z_and_m_as_attributes() {
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4267")),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Planar,
        )
        .unwrap();
        let (frame, _) =
            GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                .unwrap();
        let plan = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
        let source_point = |height| {
            Shape::Point(crate::geometry::Point::new_raw_axes(
                -100.0,
                40.0,
                crate::geometry::ZOrdinate(Some(height)),
                crate::geometry::MOrdinate(Some(-0.0)),
            ))
        };
        let Shape::Point(low) = plan.transform_shape(&source_point(-1_000.0)).unwrap() else {
            panic!("point transform retains its kind");
        };
        let Shape::Point(high) = plan.transform_shape(&source_point(1_000_000.0)).unwrap() else {
            panic!("point transform retains its kind");
        };
        assert_eq!((low.x, low.y), (high.x, high.y));
        assert_eq!(low.z(), Some(-1_000.0));
        assert_eq!(high.z(), Some(1_000_000.0));
        assert_eq!(low.m().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(high.m().unwrap().to_bits(), (-0.0_f64).to_bits());
        let mut x = [-100.0, -100.0];
        let mut y = [40.0, 40.0];
        let mut z = [-1_000.0, 1_000_000.0];
        plan.transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
        assert_eq!(x[0], x[1]);
        assert_eq!(y[0], y[1]);
        assert_eq!(z, [-1_000.0, 1_000_000.0]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn three_dimensional_geometry_transform_uses_its_z_coordinate() {
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4978")),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4979")),
            GeometryModel::Planar,
        )
        .unwrap();
        let (frame, _) =
            GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                .unwrap();
        let plan = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
        let source_point = Shape::Point(crate::geometry::Point::new_raw_axes(
            6_379_137.0,
            0.0,
            crate::geometry::ZOrdinate(Some(0.0)),
            crate::geometry::MOrdinate(Some(17.0)),
        ));
        let Shape::Point(point) = plan.transform_shape(&source_point).unwrap() else {
            panic!("point transform retains its kind");
        };
        assert!(point.x.abs() < 1.0e-10);
        assert!(point.y.abs() < 1.0e-10);
        assert!((point.z().unwrap() - 1_000.0).abs() < 1.0e-6);
        assert_eq!(point.m(), Some(17.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geocentric_source_requires_z_for_a_two_dimensional_target() {
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4978")),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Planar,
        )
        .unwrap();
        let (frame, _) =
            GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                .unwrap();
        let plan = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
        let source_point = Shape::Point(crate::geometry::Point::new_raw_axes(
            4_517_590.878_848_932,
            0.0,
            crate::geometry::ZOrdinate(Some(4_487_348.408_865_919)),
            crate::geometry::MOrdinate(None),
        ));
        let Shape::Point(point) = plan.transform_shape(&source_point).unwrap() else {
            panic!("point transform retains its kind");
        };
        // WGS84's ellipsoid maps this geocentric coordinate to latitude 45°.
        assert!((point.y - 45.0).abs() < 1.0e-9);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geometry_epoch_motion_rejects_selected_time_label_only_operation() {
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:7789"), 2010.0),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:7789"), 2020.0),
            GeometryModel::Planar,
        )
        .unwrap();
        let (frame, _) =
            GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                .unwrap();
        let geometry = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
        let mut x = [3_400_000.0];
        let mut y = [-4_400_000.0];
        let mut z = [3_100_000.0];
        let error = geometry
            .transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap_err();
        assert!(
            error.to_string().contains(
                "selected coordinate operation does not provide the requested point motion"
            )
        );
        let original = Shape::Point(crate::geometry::Point::new_raw_axes(
            3_400_000.0,
            -4_400_000.0,
            crate::geometry::ZOrdinate(Some(3_100_000.0)),
            crate::geometry::MOrdinate(Some(7.0)),
        ));
        geometry.transform_shape(&original).unwrap_err();
        assert_eq!(
            original,
            Shape::Point(crate::geometry::Point::new_raw_axes(
                3_400_000.0,
                -4_400_000.0,
                crate::geometry::ZOrdinate(Some(3_100_000.0)),
                crate::geometry::MOrdinate(Some(7.0)),
            ))
        );

        // Raw coordinate transforms retain PROJ's ordinary operation policy.
        let raw = TransformPlan::new_with_options("EPSG:7789", "EPSG:7789", TransformOptions {
            source_epoch: Some(2010.0),
            target_epoch: Some(2020.0),
            ..TransformOptions::default()
        })
        .unwrap();
        let mut x = [3_400_000.0];
        let mut y = [-4_400_000.0];
        let mut z = [3_100_000.0];
        raw.transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geometry_epoch_motion_requires_the_grid_selected_for_each_coordinate() {
        use crate::crs::runtime::{ConfigUpdate, configure_runtime};
        use crate::geometry::space::{GeometryModel, Space};

        struct RestoreConfig(crate::crs::RuntimeConfig);
        impl Drop for RestoreConfig {
            fn drop(&mut self) {
                configure_runtime(
                    ConfigUpdate::Set(self.0.search_paths.clone()),
                    ConfigUpdate::Set(self.0.user_writable_directory.clone()),
                )
                .expect("restore CRS runtime configuration");
            }
        }

        let previous = crate::crs::runtime_state_snapshot().unwrap();
        let _restore = RestoreConfig((*previous.config).clone());
        let fixtures = crate::test_support::package_path("tests/fixtures");
        configure_runtime(
            ConfigUpdate::Set(Some(vec![fixtures])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        let grid = "ca_nrc_NAD83v70VG.tif";
        assert!(crate::crs::grid_info(grid).unwrap().available);

        let make_plan = |source_epoch, target_epoch| {
            let source = Space::new(
                Frame::CrsEpoch(crs_arc_static("EPSG:8254"), source_epoch),
                GeometryModel::Planar,
            )
            .unwrap();
            let target = Space::new(
                Frame::CrsEpoch(crs_arc_static("EPSG:8254"), target_epoch),
                GeometryModel::Planar,
            )
            .unwrap();
            let (frame, _) =
                GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                    .unwrap();
            TransformPlan::from_geometry_frame(frame.unwrap()).unwrap()
        };
        let forward = make_plan(2010.0, 2020.0);
        let mut x = [-100.0];
        let mut y = [60.0];
        let mut z = [100.0];
        forward
            .transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
        assert!(
            (x[0] + 100.0).abs() > 1e-10
                || (y[0] - 60.0).abs() > 1e-10
                || (z[0] - 100.0).abs() > 1e-4,
            "a selected velocity grid must move the coordinate"
        );
        let (mut inverse_x, mut inverse_y, mut inverse_z) = (x, y, z);
        let mut inverse_time = [2020.0];
        let TransformOperation::Proj {
            source,
            target,
            options,
        } = &forward.operation
        else {
            panic!("point motion uses the selected PROJ operation");
        };
        with_proj_pipeline_at(
            source,
            target,
            options,
            &forward.state,
            &forward.execution,
            |pipeline| {
                pipeline.transform_lanes(
                    &mut inverse_x,
                    &mut inverse_y,
                    Some(&mut inverse_z),
                    Some(&mut inverse_time),
                    ProjDirection::Inverse,
                    &forward.execution,
                )
            },
        )
        .unwrap();
        assert!((inverse_x[0] + 100.0).abs() < 1e-8);
        assert!((inverse_y[0] - 60.0).abs() < 1e-8);
        assert!((inverse_z[0] - 100.0).abs() < 1e-3);
        let reverse = make_plan(2020.0, 2010.0);
        reverse
            .transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
        assert!((x[0] + 100.0).abs() < 1e-8);
        assert!((y[0] - 60.0).abs() < 1e-8);
        assert!((z[0] - 100.0).abs() < 1e-3);

        // Same CRS labels still select real point motion for a directed
        // polygon, before admitting its written vertices in the Planar model.
        let spherical = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:8254"), 2010.0),
            GeometryModel::Spherical,
        )
        .unwrap();
        let planar = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:8254"), 2020.0),
            GeometryModel::Planar,
        )
        .unwrap();
        let motion = crate::crs::SpaceCoordinateTransform::new(
            &spherical,
            planar,
            TransformOptions::default(),
        )
        .unwrap();
        let Shape::Polygon(exterior) =
            crate::io::parse_wkt("POLYGON Z ((-101 59 100,-101 61 100,-99 61 100,-101 59 100))")
                .unwrap()
        else {
            unreachable!();
        };
        let exterior = exterior.into_directed_surface();
        let Shape::Polygon(mapped) = motion
            .transform_vertices(&Shape::Polygon(exterior.clone()))
            .unwrap()
        else {
            panic!("vertex motion must retain polygon kind");
        };
        assert!(!mapped.is_surface());
        let original = exterior.shell().unwrap();
        let moved = mapped.shell().unwrap();
        assert_eq!(moved.len(), original.len());
        for (before, after) in original.points().zip(moved.points()) {
            let (mut lon, mut lat, mut height) = ([before.x], [before.y], [before.z().unwrap()]);
            forward
                .transform_coordinates(&mut lon, &mut lat, crate::Zt::Z(&mut height))
                .unwrap();
            assert!((after.x - lon[0]).abs() < 1e-10);
            assert!((after.y - lat[0]).abs() < 1e-10);
            assert!((after.z().unwrap() - height[0]).abs() < 1e-6);
            assert!((after.z().unwrap() - before.z().unwrap()).abs() > 1e-4);
        }

        // The second point lies outside the velocity grid. A successful first
        // coordinate must not make a batch-wide motion decision for it.
        let mut x = [-100.0, 0.0];
        let mut y = [60.0, 0.0];
        let mut z = [100.0, 100.0];
        let failure = forward
            .transform_coordinates_indexed(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap_err();
        assert_eq!(failure.coordinate, Some(1));

        configure_runtime(
            ConfigUpdate::Set(Some(vec![crate::test_support::package_path("src")])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        assert!(!crate::crs::grid_info(grid).unwrap().available);
        let source = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:8254"), 2010.0),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:8254"), 2020.0),
            GeometryModel::Planar,
        )
        .unwrap();
        let (frame, _) =
            GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                .unwrap();
        // Plan construction is lazy; the absent grid is observed while
        // executing the selected operation, not while retaining its metadata.
        let missing = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
        let mut x = [-100.0];
        let mut y = [60.0];
        let mut z = [100.0];
        assert!(
            missing
                .transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
                .is_err()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn removing_or_retaining_an_epoch_does_not_request_motion() {
        use crate::geometry::space::{GeometryModel, Space};

        let source = Space::new(
            Frame::CrsEpoch(crs_arc_static("EPSG:7789"), 2010.0),
            GeometryModel::Planar,
        )
        .unwrap();
        for target_frame in [
            Frame::Crs(crs_arc_static("EPSG:7789")),
            Frame::CrsEpoch(crs_arc_static("EPSG:7789"), 2010.0),
        ] {
            let target = Space::new(target_frame, GeometryModel::Planar).unwrap();
            let expected = target.clone();
            let (frame, actual) =
                GeometryTransformFrame::for_spaces(&source, target, TransformOptions::default())
                    .unwrap();
            assert_eq!(actual, expected);
            let plan = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
            let original = Shape::Point(crate::geometry::Point::new_raw_axes(
                3_400_000.0,
                -4_400_000.0,
                crate::geometry::ZOrdinate(Some(3_100_000.0)),
                crate::geometry::MOrdinate(Some(7.0)),
            ));
            assert_eq!(plan.transform_shape(&original).unwrap(), original);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn proj_numeric_target_geographic_output_canonicalizes_only_longitude() {
        let plan = TransformPlan::new_with_options("EPSG:3857", "EPSG:4326", TransformOptions {
            authority: Some("EPSG".into()),
            ..TransformOptions::default()
        })
        .unwrap();
        let radius = crate::crs::WEB_MERCATOR_RADIUS;
        let mut x = [
            radius * std::f64::consts::PI,
            radius * std::f64::consts::TAU,
        ];
        let mut y = [-0.0, -0.0];
        let mut z = [3.0, 5.0];
        let mut t = [2020.0, 2021.0];
        plan.transform_coordinates(&mut x, &mut y, crate::Zt::Zt {
            z: &mut z,
            t: &mut t,
        })
        .unwrap();
        assert_eq!(x, [-180.0, 0.0]);
        assert_eq!(y.map(f64::to_bits), [(-0.0_f64).to_bits(); 2]);
        assert_eq!(z, [3.0, 5.0]);
        assert_eq!(t, [2020.0, 2021.0]);

        let forced = TransformPlan::new_with_options("EPSG:3857", "EPSG:4326", TransformOptions {
            authority: Some("EPSG".into()),
            force_over: true,
            ..TransformOptions::default()
        })
        .unwrap();
        let mut x = [
            radius * std::f64::consts::PI,
            radius * std::f64::consts::TAU,
        ];
        let mut y = [0.0, 0.0];
        forced
            .transform_coordinates(&mut x, &mut y, crate::Zt::None)
            .unwrap();
        assert_eq!(x, [180.0, 360.0]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn default_proj_source_latitude_failure_transforms_only_its_valid_prefix() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        let radians = concat!(
            "GEOGCRS[\"WGS 84 radians\",DATUM[\"World Geodetic System 1984\",",
            "ELLIPSOID[\"WGS 84\",6378137,298.257223563]],",
            "PRIMEM[\"Greenwich\",0,ANGLEUNIT[\"degree\",0.017453292519943295]],",
            "CS[ellipsoidal,2],AXIS[\"Longitude\",east,ORDER[1]],",
            "AXIS[\"Latitude\",north,ORDER[2]],ANGLEUNIT[\"radian\",1]]",
        );
        let plan = TransformPlan::new_with_options("EPSG:4326", radians, TransformOptions {
            source_epoch: Some(2020.0),
            authority: Some("EPSG".into()),
            ..TransformOptions::default()
        })
        .unwrap();
        let mut x = [10.0, 20.0, 30.0];
        let mut y = [1.0, 91.0, 2.0];
        let mut z = [3.0, 4.0, 5.0];

        let failure = plan
            .transform_coordinates_indexed(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap_err();

        assert_eq!(failure.coordinate, Some(1));
        assert!(
            failure
                .error
                .to_string()
                .contains("latitude 9.1e1 is outside the geographic coordinate domain")
        );
        assert_eq!(x[0], 10.0_f64.to_radians());
        assert_eq!(y[0], 1.0_f64.to_radians());
        assert_eq!(&x[1..], &[20.0, 30.0]);
        assert_eq!(&y[1..], &[91.0, 2.0]);
        assert_eq!(z, [3.0, 4.0, 5.0]);

        let observation = crate::crs::cache_info();
        assert_eq!(observation.last_transform_engine, Some("proj"));
        assert_eq!(observation.transform_invocations, 1);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn default_proj_source_latitude_precedes_later_backend_failure() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        let plan = TransformPlan::new_with_options("EPSG:4326", "EPSG:3857", TransformOptions {
            authority: Some("EPSG".into()),
            ..TransformOptions::default()
        })
        .unwrap();
        let mut x = [0.0, 0.0];
        let mut y = [91.0, 90.0];

        let failure = plan
            .transform_coordinates_indexed(&mut x, &mut y, crate::Zt::None)
            .unwrap_err();

        assert_eq!(failure.coordinate, Some(0));
        assert!(
            failure
                .error
                .to_string()
                .contains("latitude 9.1e1 is outside the geographic coordinate domain")
        );
        assert_eq!(x, [0.0, 0.0]);
        assert_eq!(y, [91.0, 90.0]);
        assert_eq!(crate::crs::cache_info().transform_invocations, 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn earlier_proj_domain_failure_precedes_later_invalid_source_latitude() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        let plan = TransformPlan::new_with_options("EPSG:4326", "EPSG:32660", TransformOptions {
            authority: Some("EPSG".into()),
            ..TransformOptions::default()
        })
        .unwrap();
        let mut x = [-90.0, 0.0];
        let mut y = [0.0, 91.0];

        let failure = plan
            .transform_coordinates_indexed(&mut x, &mut y, crate::Zt::None)
            .unwrap_err();

        assert_eq!(failure.coordinate, Some(0));
        assert!(
            failure
                .error
                .to_string()
                .contains("Point outside of projection domain")
        );
        assert_eq!(crate::crs::cache_info().transform_invocations, 1);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn identity_geometry_admission_is_pure_and_uses_the_source_frame() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        let plan = TransformPlan::new("EPSG:4326", "OGC:CRS84").unwrap();
        assert!(plan.is_identity());
        let before = crate::crs::cache_info();
        let valid = crate::geometry::Shape::LineString(
            crate::geometry::LineSeq::try_new(
                crate::geometry::CoordSeq::try_from_points(&[
                    crate::geometry::Point::new_raw_xy(180.0, -0.0),
                    crate::geometry::Point::new_raw_xy(540.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        plan.admit_identity_shape(&valid)
            .expect("valid aliases remain byte-preserved");
        let invalid = crate::geometry::Shape::Point(crate::geometry::Point::new_raw_xy(0.0, 91.0));
        assert!(plan.admit_identity_shape(&invalid).is_err());
        let after = crate::crs::cache_info();
        assert_eq!(after.last_transform_engine, before.last_transform_engine);
        assert_eq!(after.transform_invocations, before.transform_invocations);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn empty_bulk_bounds_do_not_acquire_proj_pipeline() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        let plan = TransformPlan::new_with_options("EPSG:4326", "EPSG:3857", TransformOptions {
            force_over: true,
            ..TransformOptions::default()
        })
        .unwrap();

        assert!(plan.transform_bounds_many(&[], 2).unwrap().is_empty());
        let info = crate::crs::cache_info();
        assert_eq!(info.last_transform_engine, None);
        assert_eq!(
            info.buckets
                .iter()
                .find(|bucket| bucket.name == "proj_pipeline")
                .unwrap()
                .entries,
            0
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn identity_bounds_share_native_endpoint_intervals_for_scalar_and_bulk() {
        let plan = TransformPlan::new("EPSG:4326", "EPSG:4326").unwrap();
        let wide_2d = (-170.0, -1.0, 170.0, 1.0);
        assert_eq!(plan.transform_bounds(wide_2d, 21).unwrap(), wide_2d);
        assert_eq!(plan.transform_bounds_many(&[wide_2d], 21).unwrap(), [
            wide_2d
        ]);

        let wide_3d = (-170.0, -1.0, 3.0, 170.0, 1.0, 4.0);
        assert_eq!(plan.transform_bounds_3d(wide_3d, 21).unwrap(), wide_3d);
        assert_eq!(plan.transform_bounds_3d_many(&[wide_3d], 21).unwrap(), [
            wide_3d
        ]);

        let near_period = (-0.1, 0.0, 359.9, 1.0);
        let scalar = plan.transform_bounds(near_period, 21).unwrap();
        assert_ne!(scalar, (-180.0, 0.0, 180.0, 1.0));
        assert_eq!(plan.transform_bounds_many(&[near_period], 21).unwrap(), [
            scalar
        ]);
        assert_eq!(scalar.0, -0.1);
        assert_eq!(
            scalar.2,
            crate::geographic::GeographicFrame::crs84()
                .longitude()
                .canonicalize(359.9)
                .unwrap()
                .get()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn force_over_identity_bounds_keep_literal_numeric_longitude_extrema() {
        let plan = TransformPlan::new_with_options("EPSG:4326", "EPSG:4326", TransformOptions {
            force_over: true,
            ..TransformOptions::default()
        })
        .unwrap();
        assert_eq!(
            plan.transform_bounds((540.0, -1.0, 550.0, 1.0), 21)
                .unwrap(),
            (540.0, -1.0, 550.0, 1.0)
        );
        let descending = (170.0, -1.0, -170.0, 1.0);
        assert_eq!(
            plan.transform_bounds(descending, 21).unwrap(),
            (-170.0, -1.0, 170.0, 1.0)
        );
        let descending_3d = (170.0, -1.0, 3.0, -170.0, 1.0, 4.0);
        assert_eq!(
            plan.transform_bounds_3d_many(&[descending_3d], 21).unwrap(),
            [(-170.0, -1.0, 3.0, 170.0, 1.0, 4.0)]
        );
    }

    #[test]
    fn pole_domain_classifier_uses_typed_projection_domain() {
        let message = "coordinate is outside the projection domain";
        let domain = GeometryErrorKind::projection_domain(message);
        let generic = GeometryErrorKind::projection(message);

        assert_eq!(domain.to_string(), format!("projection failed: {message}"));
        assert!(in_core_pole_domain_miss(&domain));
        assert!(!in_core_pole_domain_miss(&generic));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn force_over_shape_transform_keeps_unrolled_longitudes_and_edge_count() {
        let source = crate::geometry::Shape::LineString(
            crate::geometry::LineSeq::try_new(
                crate::geometry::CoordSeq::try_from_points(&[
                    crate::geometry::Point::new_raw_xy(0.0, 0.0),
                    crate::geometry::Point::new_raw_xy(41_000_000.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        let (frame, _) = GeometryTransformFrame::for_spaces(
            &Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            Space::planar(Frame::Crs(crs_arc_static("EPSG:4326"))),
            TransformOptions {
                force_over: true,
                ..TransformOptions::default()
            },
        )
        .unwrap();
        let plan = TransformPlan::from_geometry_frame(frame.unwrap()).unwrap();
        let output = plan.transform_shape(&source).unwrap();
        let crate::geometry::Shape::LineString(line) = output else {
            panic!("a raw transform retains its line");
        };
        assert_eq!(line.len(), 2);
        assert!(line.last().unwrap().x > 360.0);
    }
}
