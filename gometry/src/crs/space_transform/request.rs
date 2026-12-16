//! Geometry execution through one invocation's actual held coordinate request.
//!
//! Immutable source samplers and original-Z callbacks share this scoped view.
//! Each native call takes a short exclusive borrow; stage/grid visitors finish
//! before execution resumes. Metadata remains with the resolved coordinate owner.
//! No method falls back to reacquiring the native pipeline cache.

use std::cell::{Cell, OnceCell, RefCell};

use super::stages::{InverseDomain, InverseSurface};
use super::{SourceCoordinateSheet, SpaceCoordinateTransform, missing_physical_z};
use crate::crs::in_core::bounds::{PreparedFixed, ProjectionImage, raw_mercator};
use crate::crs::in_core::raw_web_mercator_longitude_cell;
use crate::crs::transform::TransformOutputPlan;
#[cfg(test)]
use crate::crs::transformer::GridRevision;
use crate::crs::{
    InspectionOutcome, NativeStage, ProjDirection, ProjectionTrace, SelectionPolicyReceipt,
    TransformFailure, TransformPlan, TransformRequest,
};
use crate::error::Result;
use crate::geographic::GeodeticPole;
#[cfg(test)]
use crate::geometry::space::Space;
use crate::geometry::storage::{ArrayRows, ShapeRow};
use crate::geometry::{Bounds, MOrdinate, Point, Shape, TopologyDomain, ZOrdinate};

mod mercator;
pub(super) use mercator::MercatorCut;

/// A conversion opens at most one sheet of its actual held operation.
/// No cut survives a change of selection policy.
enum ProjectionCut {
    Geographic {
        frame: crate::geographic::GeographicFrame,
        center: f64,
        inverse: InverseSurface,
    },
    Mercator(MercatorCut),
}

/// One coordinate owner with invocation-scoped, exclusive native execution.
///
/// The optional backend is absent only for an unreferenced coordinate identity.
/// This type cannot outlive `SpaceCoordinateTransform::with_request`.
pub(crate) struct SpaceCoordinateRequest<'scope> {
    owner: &'scope SpaceCoordinateTransform,
    projection_cut: RefCell<Option<ProjectionCut>>,
    request: Option<RefCell<TransformRequest<'scope>>>,
    /// Present only while the geometry controller owns provisional admission.
    selection: Cell<Option<SelectionPolicyReceipt<'scope>>>,
    /// Immutable projection arithmetic; mutable native snapshots stay per query.
    pub(super) projection_preparation: RefCell<super::stages::ProjectionPreparation>,
    /// Fixed constructor law, including an unavailable-law result, per request.
    fixed_preparation: OnceCell<Option<PreparedFixed>>,
}

/// One regular horizontal branch of the actual raw Web Mercator executor.
///
/// This borrowed capability qualifies representable endpoint observations only.
/// It grants no source address, field credit or tile-grid assignment.
pub(crate) struct RawMercatorParallel<'map, 'scope> {
    request: &'map SpaceCoordinateRequest<'scope>,
    latitude: f64,
}

impl RawMercatorParallel<'_, '_> {
    /// Execute an independently located longitude on this ordinary branch.
    pub(crate) fn observe(&self, longitude: f64) -> Result<Option<Point>> {
        if !(-180.0 < longitude && longitude < 180.0) {
            return Ok(None);
        }
        self.request
            .map_sample_xy(Point::new_raw_xy(longitude, self.latitude))
            .map(Some)
    }

    /// Check a literal output center, not a possibly overlapping error envelope.
    /// Strict directed order rules out a rounded collapse on either bank.
    pub(crate) fn matches_endpoints(
        &self,
        longitude: [&crate::geometry::ExactRational; 2],
        plane: &[[crate::geometry::ExactRational; 2]; 2],
    ) -> Result<bool> {
        use crate::geometry::ExactRational;

        let order = longitude[0].try_cmp(longitude[1])?;
        if order.is_eq()
            || plane[0][0].try_cmp(&plane[1][0])? != order
            || plane[0][1] != plane[1][1]
        {
            return Ok(false);
        }
        for (longitude, expected) in longitude.into_iter().zip(plane) {
            let x = longitude.round()?;
            if ExactRational::from_f64(x) != *longitude {
                return Ok(false);
            }
            let Some(observed) = self.observe(x)? else {
                return Ok(false);
            };
            if [observed.x, observed.y].map(ExactRational::from_f64) != *expected {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether a neighboring representable input can produce this same center.
    /// A plateau is only a reason to look for competing original addresses.
    pub(crate) fn has_adjacent_collision(&self, longitude: f64) -> Result<bool> {
        let Some(center) = self.observe(longitude)? else {
            return Ok(false);
        };
        for neighbor in [longitude.next_down(), longitude.next_up()] {
            if self.observe(neighbor)? == Some(center) {
                return Ok(true);
            }
        }
        for neighbor in [self.latitude.next_down(), self.latitude.next_up()] {
            if let Some(branch) = self.request.raw_mercator_parallel(neighbor)
                && branch.observe(longitude)? == Some(center)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// One whole-map coordinate result and its authentic same-execution trace.
///
/// A successful result owns the finalized point. A coordinate failure owns the
/// original error without manufacturing a point from partially mutated lanes;
/// the trace may still contain successful earlier native phases. The trace
/// admits neither a target point nor a source continuum.
pub(crate) struct ObservedCoordinateExecution {
    outcome: Result<Point>,
    trace: ProjectionTrace,
}

impl ObservedCoordinateExecution {
    /// Borrow the complete map outcome without discarding its trace.
    pub(crate) const fn outcome(&self) -> std::result::Result<&Point, &crate::error::Error> {
        self.outcome.as_ref()
    }

    /// Inert observations from this same held request execution.
    pub(crate) const fn trace(&self) -> &ProjectionTrace {
        &self.trace
    }

    /// Separate result and trace while keeping the original coordinate error.
    pub(crate) fn into_parts(self) -> (Result<Point>, ProjectionTrace) {
        (self.outcome, self.trace)
    }
}

#[cfg(test)]
mod tests;

/// End provisional tracking on ordinary return and panic unwinding alike.
struct SelectionScope<'state, 'request> {
    state: &'state Cell<Option<SelectionPolicyReceipt<'request>>>,
}

impl Drop for SelectionScope<'_, '_> {
    fn drop(&mut self) {
        self.state.set(None);
    }
}

/// Native failures retain their cause; private readmission interrupts may retry.
pub(crate) trait SelectionFailure {
    /// Whether native policy settlement invalidated this unpublished geometry request.
    fn selection_policy_changed(&self) -> bool;
}

impl SelectionFailure for crate::error::Error {
    fn selection_policy_changed(&self) -> bool {
        matches!(self.kind(), crate::error::ErrorKind::SelectionPolicyChanged)
    }
}

impl SelectionFailure for crate::error::BatchError {
    fn selection_policy_changed(&self) -> bool {
        match self {
            Self::Batch(error) | Self::Row { error, .. } => error.selection_policy_changed(),
        }
    }
}

impl SpaceCoordinateTransform {
    /// Lend one actual executor to all phases of a represented conversion.
    pub(crate) fn with_request<T>(
        &self,
        run: impl for<'scope> FnOnce(&SpaceCoordinateRequest<'scope>) -> Result<T>,
    ) -> Result<T> {
        self.with_native_request(|request| run(request).map_err(TransformFailure::from))
            .map_err(|failure| failure.error)
    }

    /// Keep a projected inverse on the selected executor even where canonical
    /// longitude is discontinuous. Draw on the physical chart first and lend
    /// a same-frame identity for opening it. A polar inverse has an intrinsic
    /// cut even with `force_over`, centred on its own central meridian.
    pub(crate) fn with_shape_request<T>(
        &self,
        whole: Option<&Shape>,
        mut run: impl for<'scope> FnMut(&SpaceCoordinateRequest<'scope>, Option<Self>) -> Result<T>,
    ) -> Result<T> {
        self.with_request(|request| {
            request.with_stable_selection(|| {
                request.projection_cut.take();
                let Some(shape) = whole else {
                    return run(request, None);
                };
                if let Some(cut) = request.forward_mercator_cut(shape)? {
                    request
                        .projection_cut
                        .replace(Some(ProjectionCut::Mercator(cut)));
                } else if matches!(self.target_domain(), TopologyDomain::Cartesian)
                    && let Some(operation) = &self.operation
                    && let Some(frame) = operation.target_geographic_frame()
                    && operation.source_geographic_frame().is_none()
                    && let Some(bounds) = shape.bounds()
                    && request.coordinate_box_regularity(bounds)?.is_none()
                    && let Some(inverse) = request.inverse_surface(bounds)?
                    && let Some(center) = request.longitude_cut(inverse.domain, operation)?
                {
                    request
                        .projection_cut
                        .replace(Some(ProjectionCut::Geographic {
                            frame,
                            center,
                            inverse,
                        }));
                    let chart = super::Space::restored(
                        self.target.frame().clone(),
                        super::GeometryModel::Chart,
                    );
                    let opening = Self::new_at(
                        &chart,
                        self.target.clone(),
                        crate::crs::TransformOptions::default(),
                        std::sync::Arc::clone(operation.runtime_state()),
                    )?;
                    return run(request, Some(opening));
                }
                run(request, None)
            })
        })
    }

    /// Finish dependent groups together on their actual held coordinate owners.
    ///
    /// Requests retain input order, including unreferenced identities. The
    /// composing owner supplies transforms from one captured runtime. Any
    /// selector-policy transition restages the complete callback on these same
    /// operations, including final original Z. Geometry and field effects stay
    /// unpublished in the returned value; cumulative work accounts continue
    /// across attempts. Only owned completed results pass the final guards.
    pub(crate) fn with_requests<T>(
        owners: &[&Self],
        mut run: impl for<'scope> FnMut(&[SpaceCoordinateRequest<'scope>]) -> Result<T>,
    ) -> Result<T> {
        let plans = owners
            .iter()
            .filter_map(|owner| owner.operation.as_ref())
            .collect::<Vec<_>>();
        TransformPlan::with_requests(&plans, |native| {
            let mut native = native.into_iter();
            let requests = owners
                .iter()
                .map(|&owner| SpaceCoordinateRequest {
                    owner,
                    projection_cut: RefCell::default(),
                    request: owner.operation.as_ref().map(|_| {
                        RefCell::new(native.next().expect("referenced owner has a held request"))
                    }),
                    selection: Cell::new(None),
                    projection_preparation: RefCell::default(),
                    fixed_preparation: OnceCell::new(),
                })
                .collect::<Vec<_>>();
            loop {
                for request in &requests {
                    request.selection.set(request.selection_policy_receipt());
                }
                let (result, stable) = {
                    let _scopes = requests
                        .iter()
                        .map(|request| SelectionScope {
                            state: &request.selection,
                        })
                        .collect::<Vec<_>>();
                    let result = run(&requests);
                    let stable = requests.iter().all(|request| {
                        request.selection.get() == request.selection_policy_receipt()
                    });
                    (result, stable)
                };
                match result {
                    Err(error) if error.selection_policy_changed() => {},
                    Err(error) => return Err(error.into()),
                    Ok(value) if stable => return Ok(value),
                    Ok(_) => {},
                }
            }
        })
        .map_err(|failure| failure.error)
    }

    /// Preserve logical-row identity through the same native request boundary.
    pub(crate) fn with_request_rows<T>(
        &self,
        run: impl for<'scope> FnOnce(&SpaceCoordinateRequest<'scope>) -> crate::error::BatchResult<T>,
    ) -> crate::error::BatchResult<T> {
        self.with_native_request(|request| {
            run(request).map_err(|failure| match failure {
                crate::error::BatchError::Row { row, error } => TransformFailure::at(error, row),
                crate::error::BatchError::Batch(error) => TransformFailure::from(error),
            })
        })
        .map_err(|failure| match failure.coordinate {
            Some(row) => crate::error::BatchError::Row {
                row,
                error: failure.error,
            },
            None => crate::error::BatchError::Batch(failure.error),
        })
    }

    fn with_native_request<T>(
        &self,
        run: impl for<'scope> FnOnce(
            &SpaceCoordinateRequest<'scope>,
        ) -> std::result::Result<T, TransformFailure>,
    ) -> std::result::Result<T, TransformFailure> {
        if let Some(operation) = &self.operation {
            operation.with_request(|request| {
                run(&SpaceCoordinateRequest {
                    owner: self,
                    projection_cut: RefCell::default(),
                    request: Some(RefCell::new(request)),
                    selection: Cell::new(None),
                    projection_preparation: RefCell::default(),
                    fixed_preparation: OnceCell::new(),
                })
            })
        } else {
            run(&SpaceCoordinateRequest {
                owner: self,
                projection_cut: RefCell::default(),
                request: None,
                selection: Cell::new(None),
                projection_preparation: RefCell::default(),
                fixed_preparation: OnceCell::new(),
            })
        }
    }
}

/// Native invocation inputs needed to inspect the executed stage programme.
pub(super) struct StageInvocation {
    /// Whether the actual dispatcher grants a concrete fallback law.
    pub(super) fallback: Option<crate::crs::DispatcherFallback>,
    /// Actual decimal-year source input, not a carried geometry ordinate.
    pub(super) source_epoch: Option<f64>,
    /// Source and target epochs for the requested point-motion operation.
    pub(super) motion: Option<(f64, f64)>,
}

impl<'scope> SpaceCoordinateRequest<'scope> {
    /// Actual shared native executor with the same outer point-sheet ingress.
    pub(super) fn shares_native_xy_executor(&self, other: &SpaceCoordinateRequest<'_>) -> bool {
        if !matches!(
            self.source_coordinate_sheet(),
            super::SourceCoordinateSheet::Literal
        ) || !matches!(
            other.source_coordinate_sheet(),
            super::SourceCoordinateSheet::Literal
        ) {
            return false;
        }
        match (&self.request, &other.request) {
            (Some(first), Some(second)) => {
                first.borrow().shares_native_xy_executor(&second.borrow())
            },
            _ => false,
        }
    }

    /// Actual held execution context for private source-program facts.
    ///
    /// Source epochs are real execution inputs; carried M/Z are not time lanes.
    /// The requested motion's typed-graph obligation is checked on each root.
    pub(super) fn stage_invocation_context(&self) -> Result<StageInvocation> {
        let Some(request) = &self.request else {
            return Ok(StageInvocation {
                fallback: Some(crate::crs::DispatcherFallback::Fixed),
                source_epoch: None,
                motion: None,
            });
        };
        let request = request.borrow();
        Ok(StageInvocation {
            fallback: request.dispatcher_fallback()?,
            source_epoch: request.source_epoch(),
            motion: request.point_motion(),
        })
    }

    /// Observe one original record even when its complete coordinate map fails.
    ///
    /// Source preparation, selection changes and resource-revision changes
    /// remain outer errors. A coordinate-indexed failure is retained beside
    /// the trace from that same execution. No target point is created from
    /// partially written native lanes.
    pub(crate) fn observe_sample_execution(
        &self,
        point: Point,
    ) -> Result<ObservedCoordinateExecution> {
        if self.owner.requires_physical_z && point.z().is_none() {
            return Err(missing_physical_z());
        }
        let point = self.source_coordinate_sheet().point(point)?;
        let Some(request) = &self.request else {
            return Ok(ObservedCoordinateExecution {
                outcome: Ok(point),
                trace: ProjectionTrace::default(),
            });
        };
        self.admit_selection()?;
        let mut x = [point.x];
        let mut y = [point.y];
        let mut z = point.z().map(|value| [value]);
        let zt = z.as_mut().map_or(crate::Zt::None, |values| {
            crate::Zt::Z(values.as_mut_slice())
        });
        let execution: std::result::Result<
            crate::crs::ObservedTransformExecution,
            crate::crs::TransformFailure,
        > = {
            let mut request = request.borrow_mut();
            request.execute_observed_execution(&mut x, &mut y, zt)
        };
        // A resource/selection transition invalidates the whole observation,
        // including the case where the native coordinate itself also failed.
        self.admit_selection()?;
        let execution = execution.map_err(|failure| failure.error)?;
        let outcome = execution.outcome.map(|()| {
            Point::new_raw_axes(
                x[0],
                y[0],
                ZOrdinate(z.map(|[value]| value)),
                MOrdinate(point.m()),
            )
        });
        Ok(ObservedCoordinateExecution {
            outcome,
            trace: execution.trace,
        })
    }

    /// Domain of an actually prepared fixed regular plane composition.
    ///
    /// This inspects only the actual held owner and never executes a geographic
    /// intermediate. Native inspection and stale-selection errors remain errors.
    pub(crate) fn fixed_plane_map(&self) -> Result<Option<crate::crs::FixedPlaneMap>> {
        self.admit_selection()?;
        self.in_core_operation().map_or_else(
            || self.captured_fixed_plane_map(),
            |operation| Ok(operation.fixed_plane_map()),
        )
    }

    /// Own scalar latitude/Y evaluation from this actual fixed Mercator profile.
    ///
    /// The existing local body or an actually captured fixed native constructor
    /// supplies this value. Adaptive, reader-dependent, mixed and genuinely
    /// ancillary-coupled operations return `None`. The returned
    /// geometry evaluator outlives this request but lends no source-domain,
    /// common-bank, field, membership or whole-curve guarantee.
    ///
    /// # Errors
    ///
    /// Propagates native inspection errors and selection-receipt changes.
    pub(crate) fn fixed_mercator_ordinates(
        &self,
    ) -> Result<Option<crate::crs::FixedMercatorOrdinates>> {
        if let Some(operation) = self.in_core_operation() {
            return Ok(operation.fixed_mercator_ordinates());
        }
        self.captured_fixed_mercator_ordinates()
    }

    /// Prepared local coefficients, independently of any native pipeline cache.
    pub(super) fn in_core_operation(&self) -> Option<&crate::crs::InCoreTransform> {
        self.owner
            .operation
            .as_ref()
            .and_then(crate::crs::TransformPlan::in_core_operation)
    }

    /// Share the immutable fixed-family law without retaining native guards.
    pub(super) fn prepared_fixed(&self) -> Option<&PreparedFixed> {
        self.fixed_preparation
            .get_or_init(|| PreparedFixed::capture(self.in_core_operation()?))
            .as_ref()
    }

    /// Readmit dependent images and original fields on this same held operation.
    ///
    /// Native errors remain errors. A successful call crossing the one-way
    /// selector transition interrupts provisional work before it can be used by
    /// topology or field publication. The caller stages every effect it makes.
    pub(crate) fn with_stable_selection<T, E: SelectionFailure>(
        &self,
        mut run: impl FnMut() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        // An enclosing group owns readmission of every staged result. Nested
        // phases retain that baseline instead of clearing it or publishing a
        // freshly readmitted inner result beside the group's older images.
        if self.selection.get().is_some() {
            return run();
        }
        loop {
            let before = self.selection_policy_receipt();
            self.selection.set(before);
            let result = {
                let _scope = SelectionScope {
                    state: &self.selection,
                };
                run()
            };
            match result {
                Err(error) if error.selection_policy_changed() => {},
                Err(error) => return Err(error),
                Ok(value) if before == self.selection_policy_receipt() => return Ok(value),
                Ok(_) => {},
            }
        }
    }

    /// Interrupt only tracked geometry work; raw vertex execution remains native.
    fn admit_selection(&self) -> Result<()> {
        if self.selection.get().is_some() && self.selection.get() != self.selection_policy_receipt()
        {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(())
    }

    /// Effective selector policy of this same held root, not a new cache request.
    ///
    /// Absence denotes the unreferenced identity. The receipt outlives the short
    /// RefCell borrow but cannot escape the enclosing coordinate invocation.
    pub(crate) fn selection_policy_receipt(&self) -> Option<SelectionPolicyReceipt<'scope>> {
        self.request
            .as_ref()
            .map(|request| request.borrow().selection_policy_receipt())
    }

    /// Actual request policy's omission of Z from its horizontal native pass.
    ///
    /// This is not the capability to issue a separate XY-only geometry sample.
    /// A physical record policy remains physical even when XY ignores its Z.
    pub(super) fn horizontal_input_is_heightless(&self) -> Result<bool> {
        self.request.as_ref().map_or(Ok(false), |request| {
            request.borrow().horizontal_input_is_heightless()
        })
    }

    /// Exact output Space, independent of sampled geometry.
    #[cfg(test)]
    pub(crate) const fn target(&self) -> &Space {
        self.owner.target()
    }
    /// Actual coordinate identity, independently of geometric models.
    pub(crate) fn is_coordinate_identity(&self) -> bool {
        self.owner.is_coordinate_identity()
    }

    /// Literal XY reaches Cartesian output unchanged; does not qualify a Chart interval's bank.
    pub(crate) fn is_literal_cartesian_identity(&self) -> bool {
        self.is_coordinate_identity()
            && matches!(
                self.target_domain(),
                crate::geometry::TopologyDomain::Cartesian
            )
            && matches!(
                self.source_coordinate_sheet(),
                crate::crs::SourceCoordinateSheet::Literal
            )
    }

    /// Whether this supplied record can observe an XY subdivision capability.
    ///
    /// Missing physical height leaves the capability unresolved. A present
    /// height still goes through ordinary execution and its genuine errors.
    pub(super) fn can_observe_subdivision_source(&self, point: Point) -> Result<bool> {
        Ok(point.z().is_some() || self.horizontal_xy_independent()?)
    }

    /// Metadata positives or a complete actual fixed programme establish XY independence.
    ///
    /// Inspection borrows this already held request. It never reenters the
    /// owner's request cache, weakens datum equivalence or executes a probe.
    fn horizontal_xy_independent(&self) -> Result<bool> {
        Ok(!self.owner.metadata_horizontal_map_depends_on_height()?
            || !self.owner.requires_physical_z && self.captured_xy_independence()?)
    }

    /// Admit represented curves/areas independently of original record heights.
    pub(crate) fn admit_continuum(&self) -> Result<()> {
        if !self.horizontal_xy_independent()? {
            return Err(SpaceCoordinateTransform::continuum_height_error());
        }
        Ok(())
    }

    /// Resolve an actual raw Mercator range without selecting another executor.
    ///
    /// Endpoint frames must be the same degree/Greenwich frames used by the raw
    /// family; other in-core compositions retain their own domain/range owners.
    pub(super) fn raw_mercator_image(&self, source: Bounds) -> Option<ProjectionImage> {
        let operation = self.owner.operation.as_ref()?;
        let local = self.in_core_operation()?;
        match local {
            crate::crs::InCoreTransform::RawWebMercatorForward
                if operation.source_geographic_frame()
                    == Some(crate::geographic::GeographicFrame::crs84()) => {},
            crate::crs::InCoreTransform::RawWebMercatorInverse
                if operation.target_geographic_frame()
                    == Some(crate::geographic::GeographicFrame::crs84()) => {},
            crate::crs::InCoreTransform::RawWebMercatorForward
            | crate::crs::InCoreTransform::RawWebMercatorInverse
            | crate::crs::InCoreTransform::One(_)
            | crate::crs::InCoreTransform::Two { .. } => return None,
        }
        raw_mercator::image(local, source)
    }
    /// Source-model spelling at the actual raw executor's ingress.
    pub(crate) fn source_coordinate_sheet(&self) -> SourceCoordinateSheet {
        self.owner.source_coordinate_sheet()
    }
    /// Fixed raw Mercator capability of this same executor.
    pub(crate) fn is_raw_web_mercator_forward(&self) -> bool {
        self.owner.is_raw_web_mercator_forward()
    }
    /// Borrow the ordinary constant-latitude law of this actual raw executor.
    pub(crate) fn raw_mercator_parallel(
        &self,
        latitude: f64,
    ) -> Option<RawMercatorParallel<'_, 'scope>> {
        (self.is_raw_web_mercator_forward()
            && matches!(self.source_domain(), TopologyDomain::Chart(frame) if frame == crate::geographic::GeographicFrame::crs84())
            && matches!(self.target_domain(), TopologyDomain::Cartesian)
            && -90.0 < latitude && latitude < 90.0)
            .then_some(RawMercatorParallel { request: self, latitude })
    }

    /// Longitude construction evidence for the same raw-forward sample.
    ///
    /// The observed ordinate must agree with the executor's prepared longitude.
    /// No source-location or latitude uncertainty is included.
    pub(crate) fn raw_web_mercator_longitude_cell(
        &self,
        input: Point,
        observed: Point,
    ) -> Result<Option<[crate::geometry::ExactRational; 2]>> {
        if !self.is_raw_web_mercator_forward() {
            return Ok(None);
        }
        let prepared = self.source_coordinate_sheet().point(input)?;
        raw_web_mercator_longitude_cell(prepared.x, observed.x)
    }
    /// Original curve and point-identity domain.
    pub(crate) fn source_domain(&self) -> TopologyDomain {
        self.owner.source_domain()
    }

    /// Report a Source-established excluded whole-geometry map on this operation.
    pub(crate) fn noninjective_geometry_error(&self) -> crate::error::Error {
        crate::crs::CrsError::transform(
            self.owner.source_crs().unwrap_or("unreferenced"),
            self.owner.target.crs_str().unwrap_or("unreferenced"),
            "whole-shape conversion does not support a folded or multiply-covered areal map",
        )
    }
    /// Resolved geographic axes of this same operation's source CRS, if present.
    pub(super) fn source_geographic_frame(&self) -> Option<crate::geographic::GeographicFrame> {
        self.owner
            .operation
            .as_ref()
            .and_then(TransformPlan::source_geographic_frame)
    }

    /// Geographic output axes retained by this same prepared operation.
    pub(super) fn target_geographic_frame(&self) -> Option<crate::geographic::GeographicFrame> {
        self.owner
            .operation
            .as_ref()
            .and_then(TransformPlan::target_geographic_frame)
    }
    /// Requested target curve and point-identity domain.
    pub(crate) fn target_domain(&self) -> TopologyDomain {
        self.chart_cut().map_or_else(
            || self.owner.target_domain(),
            |(frame, _)| TopologyDomain::Chart(frame),
        )
    }

    fn chart_cut(&self) -> Option<(crate::geographic::GeographicFrame, f64)> {
        match self.projection_cut.borrow().as_ref()? {
            ProjectionCut::Geographic { frame, center, .. } => Some((*frame, *center)),
            ProjectionCut::Mercator(_) => None,
        }
    }

    /// Projected cut and original-longitude partition of a shifted Mercator.
    pub(crate) fn shifted_mercator(&self) -> Option<MercatorCut> {
        match self.projection_cut.borrow().as_ref()? {
            ProjectionCut::Mercator(cut) => Some(*cut),
            ProjectionCut::Geographic { .. } => None,
        }
    }

    fn longitude_cut(
        &self,
        domain: InverseDomain,
        operation: &TransformPlan,
    ) -> Result<Option<f64>> {
        if operation.computed_geographic_frame().is_some() {
            return Ok(Some(0.0));
        }
        // Force-over preserves travel on an unrolled cylinder. A polar
        // inverse still has atan2's branch, relative to its emitted origin.
        match domain {
            InverseDomain::Polar { origin, .. } => Ok(Some(self.map_sample_xy(origin)?.x)),
            InverseDomain::Mercator { .. } | InverseDomain::Regional { .. } => Ok(None),
        }
    }

    /// Use the cut's existing whole-source admission, or qualify the
    /// supplied planar complex for a physical geographic target.
    pub(crate) fn inverse_domain(
        &self,
        bounds: impl FnOnce() -> Result<Option<Bounds>>,
    ) -> Result<Option<InverseDomain>> {
        if let Some(ProjectionCut::Geographic { inverse, .. }) = &*self.projection_cut.borrow() {
            return Ok(Some(inverse.domain));
        }
        if self.is_coordinate_identity()
            || matches!(self.target_domain(), TopologyDomain::Cartesian)
            || self.source_geographic_frame().is_some()
        {
            return Ok(None);
        }
        if let Some((excluded, origin)) = self.polar_inverse_reference() {
            return Ok(Some(InverseDomain::Polar { excluded, origin }));
        }
        let Some(source) = bounds()? else {
            return Ok(None);
        };
        Ok(self.inverse_surface(source)?.map(|inverse| inverse.domain))
    }

    pub(crate) fn inverse_partitions(
        &self,
        source: impl FnOnce() -> Result<[Point; 2]>,
    ) -> Result<Vec<f64>> {
        let borrow = self.projection_cut.borrow();
        let Some(ProjectionCut::Geographic { inverse, .. }) = &*borrow else {
            unreachable!("geographic cut requested")
        };
        inverse.partitions(self, source)
    }

    pub(crate) fn cut_center(&self) -> Option<f64> {
        self.chart_cut().map(|(_, center)| center)
    }

    /// Omitted source pole and physical orientation of the actual polar forward.
    ///
    /// Local and captured native constructors lend the same source-domain fact.
    /// Coordinate execution, fields and literal publication remain independent.
    pub(crate) fn polar_forward_domain(&self) -> Result<Option<(GeodeticPole, bool)>> {
        self.admit_selection()?;
        let domain = if let Some(pole) = self.owner.planar_map_excluded_pole() {
            Some((pole, false))
        } else {
            self.captured_polar_forward_domain()?
        };
        self.admit_selection()?;
        Ok(domain)
    }
    /// Known excluded original coordinate of the actual planar projection.
    pub(crate) fn planar_map_excluded_point(&self) -> Result<Option<Point>> {
        self.owner.planar_map_excluded_point()
    }
    /// Existing polar inverse's fixed source origin and omitted pole.
    pub(crate) fn polar_inverse_reference(&self) -> Option<(GeodeticPole, Point)> {
        self.owner.polar_inverse_reference()
    }
    pub(super) fn fixed_mercator_quarter(&self) -> Option<f64> {
        self.owner.mercator_inverse_longitude_step()
    }

    /// Whether an optional XY-only geometry observation can execute authentically.
    ///
    /// A supplied record Z does not help: `map_sample_xy` discards that lane.
    /// Keep physical-record admission separate from subdivision capability and
    /// decline the optional observation rather than manufacturing missing height.
    pub(crate) fn can_map_sample_xy(&self) -> Result<bool> {
        Ok(self.is_coordinate_identity()
            || !self.owner.requires_physical_z && self.horizontal_xy_independent()?)
    }

    /// Execute geometric XY without inventing an original record height.
    ///
    /// An identity needs no height to observe XY. Other represented maps must
    /// first pass continuum admission; original records retain their independent
    /// physical-height requirement.
    pub(crate) fn map_sample_xy(&self, point: Point) -> Result<Point> {
        if let Some(cut) = self.shifted_mercator() {
            return cut.project(self, point, None);
        }
        if self.is_coordinate_identity() {
            self.execute_sample(point.to_xy()).map(|(point, _)| point)
        } else {
            let mapped = self.map_sample_record(point.to_xy())?;
            if let Some((frame, center)) = self.chart_cut() {
                return frame
                    .canonical_computed_point(mapped.with_xy_raw(mapped.x - center, mapped.y))
                    .map_err(|error| crate::crs::CrsError::invalid(error.to_string()));
            }
            Ok(mapped)
        }
    }

    /// Execute one original record before contributor aggregation.
    pub(crate) fn map_sample_record(&self, point: Point) -> Result<Point> {
        self.map_record(point, false).map(|(point, _)| point)
    }

    /// Observe the actual selected operation and its native attempts.
    ///
    /// Returned metadata does not admit the source continuum between samples.
    pub(crate) fn map_sample_record_observed(
        &self,
        point: Point,
    ) -> Result<(Point, ProjectionTrace)> {
        self.map_record(point, true)
    }

    fn map_record(&self, point: Point, observe: bool) -> Result<(Point, ProjectionTrace)> {
        if observe {
            let observed: crate::crs::ObservedCoordinateExecution =
                self.observe_sample_execution(point)?;
            let (outcome, trace) = observed.into_parts();
            Ok((outcome?, trace))
        } else {
            if self.owner.requires_physical_z && point.z().is_none() {
                return Err(missing_physical_z());
            }
            self.execute_sample(point)
        }
    }

    /// Execute admitted sample lanes through this same held backend and guards.
    fn execute_sample(&self, point: Point) -> Result<(Point, ProjectionTrace)> {
        let point = self.source_coordinate_sheet().point(point)?;
        let Some(request) = &self.request else {
            return Ok((point, ProjectionTrace::default()));
        };
        self.admit_selection()?;
        let mut x = [point.x];
        let mut y = [point.y];
        let mut z = point.z().map(|value| [value]);
        let zt = z.as_mut().map_or(crate::Zt::None, |values| {
            crate::Zt::Z(values.as_mut_slice())
        });
        let trace = {
            let mut request = request.borrow_mut();
            request
                .execute(&mut x, &mut y, zt)
                .map_err(|failure| failure.error)?;
            ProjectionTrace::default()
        };
        self.admit_selection()?;
        Ok((
            Point::new_raw_axes(
                x[0],
                y[0],
                ZOrdinate(z.map(|[value]| value)),
                MOrdinate(point.m()),
            ),
            trace,
        ))
    }

    /// Transform each actual original Z on this same held native operation.
    pub(crate) fn map_sample_z(&self, point: Point, z: f64) -> Result<f64> {
        let point = self.source_coordinate_sheet().point(point)?;
        self.admit_selection()?;
        let value = self.request.as_ref().map_or(Ok(z), |request| {
            request
                .borrow_mut()
                .transform_geometry_z(point.x, point.y, z)
        })?;
        self.admit_selection()?;
        Ok(value)
    }

    /// Transform stored vertices with identity and target-model admission.
    ///
    /// Geometry kind and component layout are retained; intervening curves are
    /// not mapped.
    ///
    /// This is also the point/point-member path inside represented conversion;
    /// it must not call the ambient plan while its cache borrow is held.
    pub(crate) fn transform_vertices(&self, shape: &Shape) -> Result<Shape> {
        self.transform_vertices_on_sheet(shape, self.source_coordinate_sheet())
    }

    /// A coordinate identity can still change the source longitude spelling
    /// when a geographic point is drawn in a literal plane.
    pub(crate) fn transform_vertices_on_sheet(
        &self,
        shape: &Shape,
        sheet: SourceCoordinateSheet,
    ) -> Result<Shape> {
        if let Some(admission) = &self.owner.identity_admission {
            admission.row(ShapeRow::Shape(shape))?;
        }
        if self.is_coordinate_identity() && matches!(sheet, SourceCoordinateSheet::Literal) {
            // Validate the borrowed shape through the identity executor. The
            // coordinate image is already present, including shared members.
            self.owner.admit_source_axes(ShapeRow::Shape(shape))?;
            self.admit_selection()?;
            let image = if let Some(operation) = &self.owner.operation {
                operation.transform_shape(shape)?
            } else {
                shape.clone()
            };
            self.admit_selection()?;
            return self.owner.admit_vertices(image);
        }
        let shape = self
            .map_vertices_indexed(&[shape], sheet)
            .map_err(|failure| failure.error)?
            .pop()
            .expect("one input shape has one vertex image");
        self.owner.admit_vertices(shape)
    }

    /// Stage selected array columns through this same held coordinate operation.
    ///
    /// Nullable layouts and coordinate-to-logical-row failures remain owned by
    /// the ordinary vertex transport. Represented geometry callers can wrap this
    /// operation in selection readmission without reacquiring the pipeline.
    pub(crate) fn transform_vertices_rows(
        &self,
        source: &ArrayRows,
        sheet: SourceCoordinateSheet,
    ) -> crate::error::BatchResult<ArrayRows> {
        self.owner
            .transform_vertices_rows_in_request(source, self, sheet)
    }

    /// Bulk stored-record mapping with failures in the input shape namespace.
    fn map_vertices_indexed(
        &self,
        shapes: &[&Shape],
        sheet: SourceCoordinateSheet,
    ) -> std::result::Result<Vec<Shape>, TransformFailure> {
        if self.owner.requires_physical_z {
            for (index, shape) in shapes.iter().enumerate() {
                if let Err(error) = self.owner.admit_source_axes(ShapeRow::Shape(shape)) {
                    if index != 0 {
                        let (prior, _) = shapes.split_at(index);
                        self.map_vertices_indexed(prior, sheet)?;
                    }
                    return Err(TransformFailure::at(error, index));
                }
            }
        }
        let mut output = TransformOutputPlan::try_new(shapes)?;
        output.execute_indexed(|x, y, z| {
            for (index, longitude) in x.iter_mut().enumerate() {
                *longitude = sheet
                    .longitude(*longitude)
                    .map_err(|error| TransformFailure::at(error, index))?;
            }
            self.execute_vertex_columns(x, y, z.map_or(crate::Zt::None, crate::Zt::Z))
        })?;
        Ok(output.finish(shapes)?)
    }

    /// Bulk vertex transport using the existing computed-target chart policy.
    ///
    /// Packed callers have already selected and normalized source longitudes.
    /// Their column owner translates coordinate failures to logical rows.
    pub(super) fn execute_vertex_columns(
        &self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
    ) -> std::result::Result<(), TransformFailure> {
        self.admit_selection().map_err(TransformFailure::from)?;
        if let Some(request) = &self.request {
            request.borrow_mut().execute(x, y, zt)?;
        }
        self.admit_selection().map_err(TransformFailure::from)?;
        if let Some(frame) = self
            .owner
            .operation
            .as_ref()
            .and_then(crate::crs::TransformPlan::computed_geographic_frame)
        {
            for (index, (x, y)) in x.iter_mut().zip(y).enumerate() {
                let point = frame
                    .canonical_computed_point(Point::new_raw_xy(*x, *y))
                    .map_err(|error| {
                        TransformFailure::at(
                            crate::crs::CrsError::invalid(error.to_string()),
                            index,
                        )
                    })?;
                (*x, *y) = (point.x, point.y);
            }
        }
        Ok(())
    }

    /// Admit the final emitted target interpretation without native execution.
    pub(crate) fn admit_shape_output(&self, shape: Shape) -> Result<Shape> {
        if let Some((frame, _)) = self.chart_cut() {
            super::ReinterpretationAdmission::Chart(frame).row(ShapeRow::Shape(&shape))?;
            return Ok(shape);
        }
        self.owner.admit_shape_output(shape)
    }

    /// Copy revision identity without retaining a native reader or stage pointer.
    #[cfg(test)]
    pub(crate) fn grid_revision(&self) -> Option<GridRevision> {
        self.request
            .as_ref()
            .map(|request| request.borrow().grid_revision())
    }

    /// Inspect stages in one shorter exclusive native borrow.
    ///
    /// The callback may copy inert facts. Source evaluation and execution resume
    /// only after it has released every borrowed stage/grid view.
    pub(crate) fn visit_stages(
        &self,
        direction: ProjDirection,
        visit: impl for<'visit> FnMut(&mut NativeStage<'visit>) -> Result<()>,
    ) -> Result<InspectionOutcome> {
        self.request
            .as_ref()
            .map_or(Ok(InspectionOutcome::LocalExecutor), |request| {
                request.borrow_mut().visit_stages(direction, visit)
            })
    }
}
