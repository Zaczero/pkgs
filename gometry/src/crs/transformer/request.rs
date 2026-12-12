//! A complete geometry operation's exclusive, thread-bound execution borrow.
//!
//! The native variant keeps the execution-cache borrow until the caller returns.
//! Record, vertical and inspection work therefore use the same PJ/context.
//! Native reader visitors borrow this request for a shorter scope.
//! An adaptive PROJ suggestion is only an initial candidate. Execution owns
//! grid-coverage retries, exclusions and fallback; inspection cannot replace it.

use std::cell::{RefCell, RefMut};
use std::ops::Deref;

use super::{
    Arc, GeometryErrorKind, GeometryOrdinatePolicy, ProjPipeline, Result, TransformFailure,
    TransformOperation, TransformPlan, transform_geometry_lanes_indexed, validate_coordinate_lanes,
    with_proj_pipeline_indexed_at,
};
use crate::crs::cache::{PipelineRequest, with_proj_pipeline_requests};

mod inspect;
pub(crate) use inspect::{
    DispatcherFallback, GridActivation, GridInterpolation, GridInverseRule, GridLookupFrame,
    GridPhase, GridPhaseState, GridRevision, GridSupportStatus, GridTimeRule, GridView,
    InspectionOutcome, NativeGridNode, NativeGridSupport, NativeInvocationContext, NativeStage,
    NativeSurfaceKernel, StageEvent, StageFamily, StageFrame, StageKernel, UnitKernel,
};

#[cfg(test)]
mod tests;

/// An execution request lent only inside [`TransformPlan::with_request`].
///
/// Native execution never reacquires the thread-local pipeline cache. The
/// contained context makes this borrow neither `Send` nor `Sync`. A mutable
/// borrow serializes execution with shorter native inspection visits.
pub(crate) struct TransformRequest<'request> {
    backend: RequestBackend<'request>,
}

/// Trace retained from one actual single-coordinate execution.
///
/// `outcome` is successful only when the complete coordinate map and all
/// operation guards succeeded. A coordinate-indexed failure for the sole
/// submitted lane is retained beside the trace; setup and operation-wide
/// failures remain the enclosing `Err`.
#[derive(Debug)]
pub(crate) struct ObservedTransformExecution {
    pub(crate) trace: crate::crs::ProjectionTrace,
    pub(crate) outcome: Result<()>,
}

/// Comparison-only native selection regime within one held execution request.
///
/// Equality has meaning only for receipts from the same request/PJ. It is not
/// an operation identity, grid-availability version, reader revision or proof
/// of coordinate-domain admission. Local and fixed executors have a constant
/// trivial receipt. The request lifetime permits retaining this value across
/// short `RefCell` borrows without letting it escape the enclosing HRTB scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SelectionPolicyReceipt<'request> {
    /// Effective filter used when the actual adaptive root starts execution.
    effective_filter: bool,
    /// Retains the enclosing request lifetime, not the short getter borrow.
    _request: std::marker::PhantomData<&'request ProjPipeline>,
}

impl SelectionPolicyReceipt<'_> {
    /// Whether native nomination consults its cached grid-instantiability filter.
    ///
    /// This is policy, not availability or a resource revision. Reading it never
    /// opens a reader or discovers whether a candidate can execute.
    pub(crate) const fn filters_unavailable_candidates(self) -> bool {
        self.effective_filter
    }
}

enum RequestBackend<'request> {
    Local(&'request TransformPlan),
    Native {
        plan: &'request TransformPlan,
        pipeline: RequestPipeline<'request>,
    },
}

/// A sole request owns exclusion itself; joint requests share one gate per PJ.
#[derive(Clone, Copy)]
enum RequestPipeline<'request> {
    Exclusive(&'request ProjPipeline),
    Shared {
        pipeline: &'request ProjPipeline,
        gate: &'request RefCell<()>,
    },
}

/// Keep the shared gate borrowed through execution and native reader callbacks.
struct PipelineBorrow<'a> {
    pipeline: &'a ProjPipeline,
    _gate: Option<RefMut<'a, ()>>,
}

impl Deref for PipelineBorrow<'_> {
    type Target = ProjPipeline;

    fn deref(&self) -> &Self::Target {
        self.pipeline
    }
}

impl<'request> RequestPipeline<'request> {
    /// Borrow the retained cache identity, without taking its execution gate.
    const fn owner(self) -> &'request ProjPipeline {
        match self {
            Self::Exclusive(pipeline) | Self::Shared { pipeline, .. } => pipeline,
        }
    }

    /// Whether these requests retain the same native pipeline instance.
    fn shares_owner(self, other: RequestPipeline<'_>) -> bool {
        std::ptr::eq(self.owner(), other.owner())
    }

    fn borrow(&self) -> PipelineBorrow<'_> {
        match self {
            Self::Exclusive(pipeline) => PipelineBorrow {
                pipeline,
                _gate: None,
            },
            Self::Shared { pipeline, gate } => PipelineBorrow {
                pipeline,
                _gate: Some(gate.borrow_mut()),
            },
        }
    }

    /// Observe the same live PJ without permitting a same-key reader reentry.
    fn grid_revision(&self) -> GridRevision {
        let pipeline = self.borrow();
        // SAFETY: the enclosing cache loan owns PJ/context through this scalar
        // read, and the shared gate excludes execution while a reader is live.
        GridRevision(unsafe { proj_sys::gometry_proj_grid_revision(pipeline.transform.as_ptr()) })
    }
}

impl<'request> TransformRequest<'request> {
    /// Compare actual retained native owners and their outer XY preparation.
    ///
    /// Equal CRS strings or copied coefficients do not establish this relation.
    /// Joint cache bindings can lend the same PJ to distinct plans; epochs,
    /// and external motion are deliberately declined.
    /// Shared ownership alone does not qualify a fixed or data-free program;
    /// the caller must establish those conditions and compatibility of height inputs.
    pub(crate) fn shares_native_xy_executor(&self, other: &TransformRequest<'_>) -> bool {
        let (
            RequestBackend::Native {
                plan: first,
                pipeline: first_pipeline,
            },
            RequestBackend::Native {
                plan: second,
                pipeline: second_pipeline,
            },
        ) = (&self.backend, &other.backend)
        else {
            return false;
        };
        first_pipeline.shares_owner(*second_pipeline)
            && Arc::ptr_eq(&first.state, &second.state)
            && first.default_proj_source_frame() == second.default_proj_source_frame()
            && first.target_domain == second.target_domain
            && first.options.source_epoch.is_none()
            && second.options.source_epoch.is_none()
            && first.options.target_epoch.is_none()
            && second.options.target_epoch.is_none()
            && !self.has_point_motion()
            && !other.has_point_motion()
    }

    /// Whether the geometry executor omits Z from its horizontal native pass.
    ///
    /// The actual native generic call then supplies zero height. Original
    /// physical/vertical record execution retains its separate ordinate policy.
    pub(crate) fn horizontal_input_is_heightless(&self) -> Result<bool> {
        let plan = match &self.backend {
            RequestBackend::Local(plan) | RequestBackend::Native { plan, .. } => plan,
        };
        Ok(matches!(
            plan.geometry_ordinate_policy()?,
            GeometryOrdinatePolicy::Carry | GeometryOrdinatePolicy::SeparateVertical
        ))
    }

    /// The source-epoch lane supplied by this actual execution plan.
    pub(crate) const fn source_epoch(&self) -> Option<f64> {
        let plan = match &self.backend {
            RequestBackend::Local(plan) | RequestBackend::Native { plan, .. } => plan,
        };
        plan.options.source_epoch
    }

    /// Point motion runs outside the stage walk and needs its own source law.
    pub(crate) const fn has_point_motion(&self) -> bool {
        self.point_motion().is_some()
    }

    /// Physical observation epochs required by this actual execution plan.
    pub(crate) const fn point_motion(&self) -> Option<(f64, f64)> {
        let plan = match &self.backend {
            RequestBackend::Local(plan) | RequestBackend::Native { plan, .. } => plan,
        };
        plan.execution.point_motion()
    }

    /// Read the actual adaptive root's effective instantiability-filter regime.
    ///
    /// This read does not discover availability, open files, allocate, execute
    /// candidates or consume warnings. Capture it before and after provisional
    /// native witnesses and retain the stable receipt through later XY and
    /// original-Z work. If it changes, discard affected staged proofs/images
    /// and readmit on this same held request; do not reacquire the pipeline.
    /// Genuine execution errors and reader replacement remain separate.
    ///
    /// A first lazy availability discovery or reader open is not itself a
    /// policy change. No entry-to-exit policy rejection is imposed by
    /// `with_request`; its final reader-replacement guard remains independent.
    pub(crate) fn selection_policy_receipt(&self) -> SelectionPolicyReceipt<'request> {
        let effective_filter = match &self.backend {
            RequestBackend::Local(_) => false,
            RequestBackend::Native { pipeline, .. } => {
                let pipeline = pipeline.borrow();
                // SAFETY: the outer resolver retains this same live, thread-bound
                // PJ through the request. Native only reads root scalar policy.
                unsafe {
                    proj_sys::gometry_proj_selection_policy_receipt(pipeline.transform.as_ptr())
                        != 0
                }
            },
        };
        SelectionPolicyReceipt {
            effective_filter,
            _request: std::marker::PhantomData,
        }
    }
}

impl TransformPlan {
    /// Lend one actual executor for a complete conversion or batch.
    ///
    /// The closure cannot return a borrowed request or native view. Native
    /// diagnostics retain the ordinary cache-eviction and error policy after
    /// the closure releases its request. Call request methods, rather than
    /// this plan's execution methods, while inside the closure. A native reader
    /// replacement discards the closure's result; re-admission starts a fresh
    /// request over the still-owned original source.
    pub(crate) fn with_request<T>(
        &self,
        run: impl for<'request> FnOnce(
            TransformRequest<'request>,
        ) -> std::result::Result<T, TransformFailure>,
    ) -> std::result::Result<T, TransformFailure> {
        match &self.operation {
            TransformOperation::Identity { .. } | TransformOperation::InCore(_) => {
                run(TransformRequest {
                    backend: RequestBackend::Local(self),
                })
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
                |pipeline| {
                    let request = TransformRequest {
                        backend: RequestBackend::Native {
                            plan: self,
                            pipeline: RequestPipeline::Exclusive(pipeline),
                        },
                    };
                    request.with_stable_resources(run)
                },
            ),
        }
    }

    /// Lend a joint set of actual executors through all dependent geometry work.
    ///
    /// Plans retain their own frames, epochs and diagnostics. Equal native keys
    /// share one execution/inspection gate. Every reader guard follows the
    /// complete callback; no request or native view can escape in its result.
    /// The plans belong to one runtime snapshot captured by their composing owner.
    pub(crate) fn with_requests<T>(
        plans: &[&Self],
        run: impl for<'request> FnOnce(
            Vec<TransformRequest<'request>>,
        ) -> std::result::Result<T, TransformFailure>,
    ) -> std::result::Result<T, TransformFailure> {
        let Some(first) = plans.first() else {
            return run(Vec::new());
        };
        debug_assert!(
            plans
                .iter()
                .all(|plan| Arc::ptr_eq(&plan.state, &first.state)),
            "joint coordinate requests share their captured runtime"
        );
        first.begin_execution();
        let native = plans
            .iter()
            .filter_map(|plan| match &plan.operation {
                TransformOperation::Identity { .. } | TransformOperation::InCore(_) => None,
                TransformOperation::Proj {
                    source,
                    target,
                    options,
                } => Some(PipelineRequest {
                    source,
                    target,
                    options,
                    execution: &plan.execution,
                }),
            })
            .collect::<Vec<_>>();
        with_proj_pipeline_requests(&native, &first.state, |pipelines, bindings| {
            let gates = pipelines
                .iter()
                .map(|_| RefCell::new(()))
                .collect::<Vec<_>>();
            let mut bindings = bindings.iter();
            let requests = plans
                .iter()
                .map(|&plan| TransformRequest {
                    backend: match &plan.operation {
                        TransformOperation::Identity { .. } | TransformOperation::InCore(_) => {
                            RequestBackend::Local(plan)
                        },
                        TransformOperation::Proj { .. } => {
                            let &index =
                                bindings.next().expect("native request has a cache binding");
                            let (&pipeline, gate) =
                                pipelines.get(index).zip(gates.get(index)).expect(
                                    "native cache binding names one held pipeline and its gate",
                                );
                            RequestBackend::Native {
                                plan,
                                pipeline: RequestPipeline::Shared { pipeline, gate },
                            }
                        },
                    },
                })
                .collect::<Vec<_>>();
            TransformRequest::with_stable_requests(requests, run)
        })
    }
}

impl TransformRequest<'_> {
    /// Discard an unpublished result when any native reader was replaced.
    fn with_stable_resources<T>(
        self,
        run: impl FnOnce(Self) -> std::result::Result<T, TransformFailure>,
    ) -> std::result::Result<T, TransformFailure> {
        let observer = match &self.backend {
            RequestBackend::Local(_) => None,
            RequestBackend::Native { pipeline, .. } => Some((*pipeline, self.grid_revision())),
        };
        let result = run(self);
        if observer.is_some_and(|(pipeline, revision)| pipeline.grid_revision() != revision) {
            return Err(GeometryErrorKind::projection(
                "native grid resources changed; the request result was discarded before publication",
            ).into());
        }
        result
    }

    /// Guard every held operation after the complete joint unpublished result.
    fn with_stable_requests<T>(
        requests: Vec<Self>,
        run: impl FnOnce(Vec<Self>) -> std::result::Result<T, TransformFailure>,
    ) -> std::result::Result<T, TransformFailure> {
        let observers = requests
            .iter()
            .filter_map(|request| match request.backend {
                RequestBackend::Local(_) => None,
                RequestBackend::Native { pipeline, .. } => {
                    Some((pipeline, pipeline.grid_revision()))
                },
            })
            .collect::<Vec<_>>();
        let result = run(requests);
        if observers
            .iter()
            .any(|(pipeline, revision)| pipeline.grid_revision() != *revision)
        {
            return Err(GeometryErrorKind::projection(
                "native grid resources changed; the joint request result was discarded before publication",
            ).into());
        }
        result
    }

    /// Execute original records, retaining the target chart for shape mapping.
    ///
    /// Z follows the source CRS's carried/physical/separate-vertical policy.
    /// Explicit time wins over the source epoch; M never supplies time.
    /// Failure retains the ordinary coordinate index and diagnostic context.
    pub(crate) fn execute(
        &mut self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
    ) -> std::result::Result<(), TransformFailure> {
        self.execute_inner(x, y, zt, None)
    }

    /// Execute and observe the same native operation, including failed attempts.
    ///
    /// Observations do not admit the intervening continuum. Inspection visits
    /// and this execution are serialized by the exclusive request borrow.
    #[cfg(test)]
    pub(crate) fn execute_observed(
        &mut self,
        x: &mut [f64; 1],
        y: &mut [f64; 1],
        zt: crate::ZtLanes<'_>,
    ) -> std::result::Result<crate::crs::ProjectionTrace, TransformFailure> {
        let observed = self.execute_observed_execution(x, y, zt)?;
        match observed.outcome {
            Ok(()) => Ok(observed.trace),
            Err(error) => Err(TransformFailure::at(error, 0)),
        }
    }

    /// Execute one coordinate while retaining native observations on its failure.
    ///
    /// Only a failure attributed to the submitted coordinate becomes an
    /// `outcome` error. Validation, setup, resource, and operation-wide failures
    /// remain outer failures because they do not identify this coordinate.
    pub(crate) fn execute_observed_execution(
        &mut self,
        x: &mut [f64; 1],
        y: &mut [f64; 1],
        zt: crate::ZtLanes<'_>,
    ) -> std::result::Result<ObservedTransformExecution, TransformFailure> {
        let mut trace = crate::crs::ProjectionTrace::default();
        match self.execute_inner(x, y, zt, Some(&mut trace)) {
            Ok(()) => Ok(ObservedTransformExecution {
                trace,
                outcome: Ok(()),
            }),
            Err(TransformFailure {
                error,
                coordinate: Some(0),
            }) => Ok(ObservedTransformExecution {
                trace,
                outcome: Err(error),
            }),
            Err(failure) => Err(failure),
        }
    }

    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "native execution updates selected operation state behind the request's Rust borrow"
    )]
    fn execute_inner(
        &mut self,
        x: &mut [f64],
        y: &mut [f64],
        zt: crate::ZtLanes<'_>,
        trace: Option<&mut crate::crs::ProjectionTrace>,
    ) -> std::result::Result<(), TransformFailure> {
        let (plan, pipeline) = match &self.backend {
            RequestBackend::Local(plan) => {
                return plan.transform_coordinates_indexed_mode(x, y, zt, true, trace, None);
            },
            RequestBackend::Native { plan, pipeline } => (*plan, *pipeline),
        };
        let revision = self.grid_revision();
        let pipeline = pipeline.borrow();
        match &zt {
            crate::Zt::None => validate_coordinate_lanes(x, y, crate::Zt::None)?,
            crate::Zt::Z(z) => validate_coordinate_lanes(x, y, crate::Zt::Z(&**z))?,
            crate::Zt::T(t) => validate_coordinate_lanes(x, y, crate::Zt::T(&**t))?,
            crate::Zt::Zt { z, t } => {
                validate_coordinate_lanes(x, y, crate::Zt::Zt { z: &**z, t: &**t })?;
            },
        }
        let has_z = matches!(&zt, crate::Zt::Z(_) | crate::Zt::Zt { .. });
        let policy = if has_z {
            plan.geometry_ordinate_policy()?
        } else {
            GeometryOrdinatePolicy::Physical
        };
        let (z, time) = match zt {
            crate::Zt::None => (None, None),
            crate::Zt::Z(z) => (Some(z), None),
            crate::Zt::T(t) => (None, Some(t)),
            crate::Zt::Zt { z, t } => (Some(z), Some(t)),
        };
        let mut source_time = plan.options.source_epoch.map(|epoch| [epoch]);
        let time = time.or_else(|| source_time.as_mut().map(<[f64; 1]>::as_mut_slice));
        if time.is_none() {
            pipeline
                .require_epoch_lane()
                .map_err(TransformFailure::from)?;
        }
        let result = transform_geometry_lanes_indexed(
            &pipeline,
            plan.default_proj_source_frame(),
            x,
            y,
            z,
            time,
            policy,
            &plan.execution,
            trace,
        );
        drop(pipeline);
        if self.grid_revision() != revision {
            return Err(GeometryErrorKind::projection(
                "native grid resources changed during the request; re-admit the unpublished image",
            )
            .into());
        }
        result
    }

    /// Transform one original source Z before contributor aggregation.
    ///
    /// A carried Z is unchanged. Physical and compound vertical records use
    /// this request's held operation, including its epoch and warning policy.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "original-Z execution changes native selection state and requires the same exclusive request loan"
    )]
    pub(crate) fn transform_geometry_z(&mut self, x: f64, y: f64, z: f64) -> Result<f64> {
        let RequestBackend::Native { plan, pipeline } = &self.backend else {
            return Ok(z);
        };
        if matches!(
            plan.geometry_ordinate_policy()?,
            GeometryOrdinatePolicy::Carry
        ) {
            return Ok(z);
        }
        let revision = self.grid_revision();
        let pipeline = pipeline.borrow();
        let mut x = [x];
        let mut y = [y];
        let mut z = [z];
        let mut time = plan.options.source_epoch.map(|epoch| [epoch]);
        if time.is_none() {
            pipeline.require_epoch_lane()?;
        }
        let result = pipeline
            .transform_default_source_lanes_indexed(
                plan.default_proj_source_frame(),
                &mut x,
                &mut y,
                Some(&mut z),
                time.as_mut().map(<[f64; 1]>::as_mut_slice),
                &plan.execution,
            )
            .map_err(|failure| failure.error);
        drop(pipeline);
        if self.grid_revision() != revision {
            return Err(GeometryErrorKind::projection(
                "native grid resources changed during original Z transformation",
            ));
        }
        result?;
        Ok(z[0])
    }
}
