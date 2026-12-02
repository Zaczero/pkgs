//! Short native inspection borrows nested inside one held execution request.
//!
//! Native owns operation ordering, reader selection and stencil construction.
//! Rust owns callback containment and prevents execution while a view is live.

use std::any::Any;
use std::ffi::{CStr, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use super::{RequestBackend, TransformRequest};
use crate::crs::{ProjDirection, ProjPipeline};
use crate::error::{Error, Result};
use crate::geometry::GeometryErrorKind;
use crate::geometry::interval::Interval;

/// Result of inspecting a native capability without opening unused stages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InspectionOutcome {
    Complete,
    LocalExecutor,
    DeferredGrid,
    NotGrid,
    ResourceChanged,
    AbsentPhase,
}

/// A stage's interpolation phase; each window is in that phase's lookup frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GridPhase {
    Main,
    AuxiliaryVertical,
    HorizontalVelocity,
    VerticalVelocity,
}

impl GridPhase {
    /// Decode an actual lookup event; unknown phases grant no reader capability.
    pub(in crate::crs) const fn from_native(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::Main),
            1 => Some(Self::AuxiliaryVertical),
            2 => Some(Self::HorizontalVelocity),
            3 => Some(Self::VerticalVelocity),
            _ => None,
        }
    }

    pub(in crate::crs) const fn native(self) -> i32 {
        match self {
            Self::Main => 0,
            Self::AuxiliaryVertical => 1,
            Self::HorizontalVelocity => 2,
            Self::VerticalVelocity => 3,
        }
    }
}

/// A phase's actual relation to the enclosing native operation.
pub(crate) enum GridPhaseState {
    Available(GridPhaseRelation),
    Deferred,
    Absent,
    NotGrid,
}

/// Native phase activation; no candidate or grid selection is delegated to Rust.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GridActivation {
    Always,
    AfterNonGeographic3DMain,
}

/// Actual coordinate relation before this reader lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GridLookupFrame {
    StageInput,
    MainOutput,
    InternalCartesianToGeodetic,
}

/// Time capability of the current grid family, including resolved bracket ends.
/// Velocity tags deliberately grant no static-field law; their numerical
/// parameters remain at the native descriptor/executor until that family binds
/// its actual Cartesian lookup, ordinate and iteration model.
#[derive(Clone, Copy, Debug)]
pub(crate) enum GridTimeRule {
    None,
    Bracket { epoch: f64, final_epoch: f64 },
    FixedVelocityDelta,
    EpochVelocity,
}

impl GridTimeRule {
    fn capture(raw: &proj_sys::GometryProjGridPhase) -> Self {
        let [first, second] = raw.time_parameters;
        match raw.time_model {
            0 => Self::None,
            1 => Self::Bracket {
                epoch: first,
                final_epoch: second,
            },
            2 if first == f64::INFINITY => Self::EpochVelocity,
            2 => Self::FixedVelocityDelta,
            _ => unreachable!("pinned native time policy"),
        }
    }

    /// Whether the actual hgridshift/vgridshift four-dimensional callback enters
    /// its ordinary spatial reader. Mixed time intervals remain unresolved.
    pub(in crate::crs) fn bracket_active(self, time: Interval) -> Option<bool> {
        match self {
            Self::None => Some(true),
            Self::Bracket { epoch, final_epoch }
                if epoch.is_finite() && final_epoch.is_finite() =>
            {
                if final_epoch <= epoch || time.lower() >= epoch {
                    Some(false)
                } else if time.upper() < epoch {
                    Some(true)
                } else {
                    None
                }
            },
            Self::Bracket { .. } | Self::FixedVelocityDelta | Self::EpochVelocity => None,
        }
    }
}

/// Scalar facts copied from the actual stage owner. Input offsets are subtracted
/// before inverse main lookup and added after forward completion. A main-output
/// lookup is conditional on the main grid type; its window is not in the original
/// source frame. Internal lookup conversion is lent as a graph lookup relation.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GridPhaseRelation {
    pub(crate) activation: GridActivation,
    pub(crate) lookup_frame: GridLookupFrame,
    pub(crate) offset: [f64; 2],
    pub(crate) reference_input: bool,
    pub(crate) time: GridTimeRule,
}

/// Native replacement identity for copied support facts, not file contents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GridRevision(pub(super) u64);

/// A phase in the actual native operation's structural execution order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StageEvent {
    Enter,
    /// Prepared input, before the converter runs.
    Kernel,
    /// Returned converter output, before finalization and its child operations.
    KernelOutput,
    Leave,
    Omitted,
    LookupEnter,
    LookupLeave,
}

/// Native stage structure available to ordinary prefix-family consumers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StageFamily {
    Unclassified,
    Pipeline,
    Projection,
    AffineUnitsAxes,
    CartesianDatum,
    Stack,
    Grid,
    Time,
    Identity,
    AdaptiveSelection,
}

/// Native fallback rule, independent of nomination and successful execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DispatcherFallback {
    /// No dispatcher exists on this held native operation.
    Fixed,
    /// A dispatcher exists, but its final native fallback loop finds no entry.
    Absent,
    /// Actual alternative ordinal used if native reaches its final fallback.
    Candidate {
        /// Position in the same complete native alternative enumeration.
        ordinal: i32,
    },
}

/// Invocation obligations copied from a checked actual operation object.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NativeInvocationContext {
    /// Native replaces the incoming time lane with this coordinate epoch.
    pub(crate) coordinate_epoch: Option<f64>,
    /// Requirement checked by the actual selected-operation success path.
    pub(crate) requires_input_time: bool,
}

/// Resolved ordinary prefix data. Common parameters remain on the stage for
/// projection/Cartesian kernels; no variant claims whole-prefix range admission.
pub(crate) enum StageKernel<'stage> {
    CommonParameters,
    /// Row-major forward/reverse 4x4 coefficients. Forward adds offset after
    /// multiplication; inverse subtracts it before multiplication.
    Affine(proj_sys::GometryProjAffine),
    /// Effective signed four-lane permutation, including preserved Z/time.
    Axis(proj_sys::GometryProjAxis),
    Units(UnitKernel<'stage>),
    /// Constructor-resolved native X/Y/Z/T overwrite, identical in both directions.
    ///
    /// Active entries are 0 or 1. Active lanes take their prescribed values in
    /// the current native lane units; inactive lanes are preserved and their
    /// descriptor values are ignored.
    /// Prescribed nonfinite values grant no finite-success admission.
    CoordinateSet(proj_sys::GometryProjCoordinateSet),
    /// Current/base/rate parameters. Scale/theta arrays are base,current,rate;
    /// matrix is row-major and flags retain native rotation conventions.
    Helmert(proj_sys::GometryProjHelmert),
    /// Resolved LCC signed cone exponent, radius multiplier and radial origin.
    Radial([f64; 3]),
    /// Actual native polar mode: pole sign, signed radius multiplier and zero
    /// radial origin. A coincident LCC exponent does not grant this designation.
    Polar([f64; 3]),
    /// Native spherical `C_x`/`C_y`/`C_p`, budget and update tolerance (radians).
    Mollweide(proj_sys::GometryProjMollweide),
    /// Actual spherical/authalic radial projection profile and native guards.
    Azimuthal(proj_sys::GometryProjAzimuthal),
    /// Actual separable longitude/meridional profile, not an assumed sphere.
    Cylindrical(proj_sys::GometryProjCylindrical),
    /// Actual native AEA/LEAC cone and its directional authalic algorithm.
    EqualAreaCone(proj_sys::GometryProjEqualAreaCone),
    /// Actual signed latitude-radius cone, scalar and inverse apex profile.
    MeridionalCone(proj_sys::GometryProjMeridionalCone),
    /// Actual native latitude-dependent longitudinal width.
    Pseudocylindrical(proj_sys::GometryProjPseudocylindrical),
    /// Actual orthographic aspect, rotation and finite visibility.
    Orthographic(proj_sys::GometryProjOrthographic),
    /// Actual scaled sine/tangent latitude with coupled longitudinal width.
    TrigPseudocylindrical(proj_sys::GometryProjTrigPseudocylindrical),
    /// Actual spherical implicit or ellipsoidal meridional sinusoidal profile.
    Sinusoidal(proj_sys::GometryProjSinusoidal),
    /// Actual Gauss-sphere constructor and double stereographic scale.
    Sterea(proj_sys::GometryProjSterea),
    /// Callback-qualified scalar Mercator body, including its actual eccentricity.
    Mercator(proj_sys::GometryProjMercator),
}

/// A resolved kernel's geometric action, not its surrounding invocation/domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NativeSurfaceKernel {
    /// The actual oblique/transverse converter links identity angular kernels.
    SphericalRotation,
}

/// Actual spatial factors and pinned angular quanta. Modes 0/1/2/3 mean plain
/// scaling, quantum-pinned multiply, quantum-pinned divide and quantum ratio.
/// Native time units select calendar conversions rather than spatial scaling.
pub(crate) struct UnitKernel<'stage> {
    pub(crate) factor: [f64; 3],
    pub(crate) quantum_in: [f64; 2],
    pub(crate) quantum_out: [f64; 2],
    pub(crate) mode: [i32; 2],
    pub(crate) time_in: &'stage CStr,
    pub(crate) time_out: &'stage CStr,
}

/// Parameters of native preparation and finalization around the stage kernel.
pub(crate) type StageFrame = proj_sys::GometryProjStageFrame;

/// A native graph node lent during `visit_stages`, never a retained PJ handle.
pub(crate) struct NativeStage<'visit> {
    raw: &'visit proj_sys::GometryProjStage,
    _pipeline: std::marker::PhantomData<&'visit mut ProjPipeline>,
}

impl NativeStage<'_> {
    /// Whether this root's actual typed graph supplies the requested motion.
    /// The same native predicate remains mandatory after coordinate execution.
    pub(crate) fn admits_point_motion(&self, source: f64, target: f64) -> bool {
        // SAFETY: the visit loan retains the thread-confined stage and context,
        // excluding execution and destruction throughout this synchronous read.
        unsafe {
            proj_sys::gometry_proj_operation_point_motion(
                self.raw.stage,
                source,
                target,
                i32::from(self.raw.direction < 0),
            ) != 0
        }
    }

    /// Inspect the actual resolved link and callbacks without evaluating a point.
    ///
    /// Wrapper domain, complete-map composition and candidate choice are separate.
    pub(crate) fn surface_kernel(&self) -> Result<Option<NativeSurfaceKernel>> {
        let mut raw = std::mem::MaybeUninit::<proj_sys::GometryProjSurfaceKernel>::uninit();
        // SAFETY: this loan keeps the native stage/context live and excludes
        // execution; native success initializes the complete scalar descriptor.
        let status =
            unsafe { proj_sys::gometry_proj_surface_kernel(self.raw.stage, raw.as_mut_ptr()) };
        if status != 1 {
            return Err(GeometryErrorKind::projection(
                "native surface-kernel inspection failed",
            ));
        }
        // SAFETY: successful native inspection initialized the full descriptor.
        match unsafe { raw.assume_init() }.kind {
            0 => Ok(None),
            1 => Ok(Some(NativeSurfaceKernel::SphericalRotation)),
            _ => Err(GeometryErrorKind::projection(
                "unknown native surface-kernel law",
            )),
        }
    }

    /// Read this actual candidate's time obligations without invoking its PJ.
    ///
    /// A non-operation stage is unavailable, never a false time requirement.
    pub(crate) fn invocation_context(&self) -> Result<Option<NativeInvocationContext>> {
        let mut raw = std::mem::MaybeUninit::<proj_sys::GometryProjInvocationContext>::uninit();
        // SAFETY: the native stage loan retains the operation/context, excludes
        // execution and lends writable space for the complete copied descriptor.
        let status =
            unsafe { proj_sys::gometry_proj_invocation_context(self.raw.stage, raw.as_mut_ptr()) };
        match status {
            0 => return Ok(None),
            1 => {},
            _ => {
                return Err(GeometryErrorKind::projection(
                    "native invocation-context inspection failed",
                ));
            },
        }
        // SAFETY: native success initializes the entire scalar-only descriptor.
        let raw = unsafe { raw.assume_init() };
        let coordinate_epoch = (raw.has_coordinate_epoch != 0).then_some(raw.coordinate_epoch);
        if coordinate_epoch.is_some_and(|epoch| !epoch.is_finite()) {
            return Err(GeometryErrorKind::projection(
                "native coordinate epoch is not finite",
            ));
        }
        Ok(Some(NativeInvocationContext {
            coordinate_epoch,
            requires_input_time: raw.requires_input_time != 0,
        }))
    }

    /// Lend resolved coefficients from their actual native private owner.
    pub(crate) fn kernel(&mut self) -> Result<StageKernel<'_>> {
        let mut raw = std::mem::MaybeUninit::<proj_sys::GometryProjKernel>::uninit();
        // SAFETY: the stage remains live; raw is writable and native initializes
        // its complete view before returning a nonnegative status.
        let status = unsafe { proj_sys::gometry_proj_kernel(self.raw.stage, raw.as_mut_ptr()) };
        if status < 0 {
            return Err(GeometryErrorKind::projection(
                "native prefix parameter lending failed",
            ));
        }
        // SAFETY: success initialized every scalar and pointer field.
        let raw = unsafe { raw.assume_init() };
        Ok(match raw.kind {
            0 => StageKernel::CommonParameters,
            1 => StageKernel::Affine(raw.affine),
            2 => StageKernel::Axis(raw.axis),
            3 => StageKernel::Units(UnitKernel {
                factor: raw.units.factor,
                quantum_in: raw.units.quantum_in,
                quantum_out: raw.units.quantum_out,
                mode: raw.units.mode,
                // SAFETY: time-unit names are terminated native table spellings,
                // conservatively borrowed only through this enclosing stage.
                time_in: unsafe { CStr::from_ptr(raw.units.time_in) },
                // SAFETY: the same native time table owns this spelling.
                time_out: unsafe { CStr::from_ptr(raw.units.time_out) },
            }),
            4 => StageKernel::Helmert(raw.helmert),
            5 => StageKernel::Radial(raw.radial),
            6 => StageKernel::Polar(raw.radial),
            7 => StageKernel::Mollweide(raw.mollweide),
            8 => StageKernel::Azimuthal(raw.azimuthal),
            9 => StageKernel::Cylindrical(raw.cylindrical),
            10 => StageKernel::EqualAreaCone(raw.equal_area_cone),
            11 => StageKernel::MeridionalCone(raw.meridional_cone),
            12 => StageKernel::Pseudocylindrical(raw.pseudocylindrical),
            13 => StageKernel::Orthographic(raw.orthographic),
            14 => StageKernel::TrigPseudocylindrical(raw.trig_pseudocylindrical),
            15 => StageKernel::Sinusoidal(raw.sinusoidal),
            16 => StageKernel::Sterea(raw.sterea),
            17 => StageKernel::CoordinateSet(raw.coordinate_set),
            18 => StageKernel::Mercator(raw.mercator),
            _ => unreachable!("pinned native kernel data domain"),
        })
    }
    /// Address-only key for matching observations within this held request.
    /// This is not a reader/PJ handle and cannot be used to invoke native code.
    pub(crate) fn identity(&self) -> usize {
        self.raw.stage.addr()
    }

    /// Phase semantics from the actual opaque native owner. An unopened phase
    /// remains deferred; file-derived offsets are never guessed from defaults.
    pub(crate) fn grid_phase(&mut self, phase: GridPhase) -> Result<GridPhaseState> {
        let mut raw = std::mem::MaybeUninit::<proj_sys::GometryProjGridPhase>::uninit();
        // SAFETY: stage lives through the enclosing visit and raw is writable.
        // Native initializes the whole scalar view before returning success.
        let status = unsafe {
            proj_sys::gometry_proj_grid_phase(self.raw.stage, phase.native(), raw.as_mut_ptr())
        };
        match status {
            -2 => return Ok(GridPhaseState::Deferred),
            -3 => return Ok(GridPhaseState::NotGrid),
            -5 => return Ok(GridPhaseState::Absent),
            1 => {},
            _ => {
                return Err(GeometryErrorKind::projection(
                    "native grid phase inspection failed",
                ));
            },
        }
        // SAFETY: success establishes initialization of every scalar field.
        let raw = unsafe { raw.assume_init() };
        let activation = match raw.activation {
            0 => GridActivation::Always,
            1 => GridActivation::AfterNonGeographic3DMain,
            _ => unreachable!("pinned native phase activation"),
        };
        let lookup_frame = match raw.lookup_frame {
            0 => GridLookupFrame::StageInput,
            1 => GridLookupFrame::MainOutput,
            2 => GridLookupFrame::InternalCartesianToGeodetic,
            _ => unreachable!("pinned native lookup relation"),
        };
        let time = GridTimeRule::capture(&raw);
        Ok(GridPhaseState::Available(GridPhaseRelation {
            activation,
            lookup_frame,
            offset: raw.offset,
            reference_input: raw.reference_input != 0,
            time,
        }))
    }

    /// Read constructor-owned time policy independently of reader availability.
    ///
    /// A deferred/file-derived lookup relation remains unavailable. Only a
    /// native owner explicitly marking its logical time data known can lend it,
    /// including when an inactive bracket bypasses an earlier reader-open error.
    pub(in crate::crs) fn grid_time_rule(&self, phase: GridPhase) -> Option<GridTimeRule> {
        // SAFETY: this descriptor contains only scalar integers/doubles. Zero
        // initialization keeps unsuccessful native queries inert; no partial
        // descriptor is read without the owner's independent time_known flag.
        let mut raw = unsafe {
            std::mem::MaybeUninit::<proj_sys::GometryProjGridPhase>::zeroed().assume_init()
        };
        // SAFETY: the thread-bound visit retains the stage and writable scalar
        // descriptor, excluding execution/destruction for this synchronous read.
        let status = unsafe {
            proj_sys::gometry_proj_grid_phase(self.raw.stage, phase.native(), &raw mut raw)
        };
        (matches!(status, 1 | -1 | -2) && raw.time_known != 0).then(|| GridTimeRule::capture(&raw))
    }
    pub(crate) const fn method(&self) -> Option<&CStr> {
        // SAFETY: native lends its terminated method spelling through the visit.
        unsafe { optional_text(self.raw.method) }
    }

    /// Held ISO operation name, independently of an executable method spelling.
    #[cfg(test)]
    pub(crate) fn operation_name(&self) -> Option<&CStr> {
        // SAFETY: the synchronous visit retains the PJ and its ISO object's
        // immutable name. This read performs no construction or grid discovery.
        unsafe { optional_text(proj_sys::proj_get_name(self.raw.stage)) }
    }

    /// Whether native has a numerical callback in this actual direction.
    ///
    /// On a non-dispatcher, absence proves an empty finite-success branch, not
    /// non-execution: preparation, errors, warnings and retries may still occur.
    /// Synthetic adaptive roots dispatch separately from these callbacks.
    pub(crate) const fn has_directional_kernel(&self) -> bool {
        self.raw.has_directional_kernel != 0
    }

    pub(crate) const fn family(&self) -> StageFamily {
        match self.raw.family {
            1 => StageFamily::Pipeline,
            2 => StageFamily::Projection,
            3 => StageFamily::AffineUnitsAxes,
            4 => StageFamily::CartesianDatum,
            5 => StageFamily::Stack,
            6 => StageFamily::Grid,
            7 => StageFamily::Time,
            8 => StageFamily::Identity,
            9 => StageFamily::AdaptiveSelection,
            _ => StageFamily::Unclassified,
        }
    }

    pub(crate) fn event(&self) -> StageEvent {
        match self.raw.event {
            0 => StageEvent::Enter,
            1 => StageEvent::Kernel,
            2 => StageEvent::Leave,
            3 => StageEvent::Omitted,
            4 => StageEvent::LookupEnter,
            5 => StageEvent::LookupLeave,
            6 => StageEvent::KernelOutput,
            _ => unreachable!("the pinned native stage event domain"),
        }
    }

    /// Effective native direction after pipeline inversion/omission handling.
    pub(crate) const fn direction(&self) -> i32 {
        self.raw.direction
    }
    /// Candidate ordinal in this attached executor, not a globally stable ID.
    pub(crate) const fn candidate(&self) -> i32 {
        self.raw.candidate
    }
    /// Nested stage depth; phases of the same stage retain the same depth.
    pub(crate) const fn depth(&self) -> i32 {
        self.raw.depth
    }
    /// Native `PJ_IO_UNITS` domains, not original or newly selected CRS labels.
    pub(crate) const fn units(&self) -> [i32; 2] {
        [self.raw.input_units, self.raw.output_units]
    }
    /// Candidate source/destination validity rectangles; only nominations.
    pub(crate) fn candidate_bounds(&self) -> Option<&[f64; 8]> {
        (self.raw.flags & 32 != 0).then_some(&self.raw.candidate_bounds)
    }
    /// Native candidate rectangle conventions: source/destination lon-lat or
    /// lat-lon degrees (bits0..3), geocentric lookup converters (bits4..5),
    /// cached instantiability known/value (bits6..7). The latter is a pure
    /// native cache view, not discovery or coordinate-domain evidence.
    pub(crate) const fn candidate_flags(&self) -> i32 {
        self.raw.candidate_flags
    }
    /// Native over/geoc/geocentric/skip-prepare/skip-finalize bits.
    pub(crate) const fn preparation_flags(&self) -> i32 {
        self.raw.flags & 31
    }

    pub(crate) const fn frame(&self) -> StageFrame {
        self.raw.frame
    }

    /// Lend actual native parameter spellings, including stage-specific settings.
    pub(crate) fn visit_parameters<F: FnMut(&CStr) -> Result<()>>(
        &mut self,
        visit: F,
    ) -> Result<()> {
        unsafe extern "C" fn capture<F: FnMut(&CStr) -> Result<()>>(
            text: *const c_char,
            data: *mut c_void,
        ) -> i32 {
            // SAFETY: native calls synchronously with this live callback state
            // and a terminated parameter borrowed from the enclosing stage.
            let state = unsafe { &mut *data.cast::<Visitor<F>>() };
            state.call(|visit| {
                // SAFETY: PROJ passes the NUL-terminated parameter from the held PJ
                // list, not a nullable string. The visitor only borrows it here.
                visit(unsafe { CStr::from_ptr(text) })
            })
        }
        let mut state = Visitor::new(visit);
        // SAFETY: the stage and callback state remain live through this visit;
        // callback containment prevents Rust unwinding across the native ABI.
        let status = unsafe {
            proj_sys::gometry_proj_visit_parameters(
                self.raw.stage,
                Some(capture::<F>),
                std::ptr::from_mut(&mut state).cast(),
            )
        };
        state.finish(status).map(|_| ())
    }

    /// Lend selected native interpolation support in a bounded lookup-frame window.
    ///
    /// This does not pull the window back into the original source. Native
    /// performs hierarchy precedence and stencil activation subdivision,
    /// including boundary strata. A deferred stage remains unopened.
    pub(crate) fn visit_grid_window<F: for<'grid> FnMut(GridView<'grid>) -> Result<()>>(
        &mut self,
        phase: GridPhase,
        window: [f64; 4],
        visit: F,
    ) -> Result<InspectionOutcome> {
        unsafe extern "C" fn node<F: for<'grid> FnMut(GridView<'grid>) -> Result<()>>(
            raw: *const proj_sys::GometryProjGridNode,
            data: *mut c_void,
        ) -> i32 {
            // SAFETY: native lends this initialized node and exclusive callback
            // state only until the synchronous callback returns.
            let state = unsafe { &mut *data.cast::<Visitor<F>>() };
            state.call(|visit| {
                // SAFETY: the synchronous native walker passes the address of an
                // initialized node descriptor; the visitor cannot retain the borrow.
                visit(GridView::Node(NativeGridNode(unsafe { &*raw })))
            })
        }
        unsafe extern "C" fn cell<F: for<'grid> FnMut(GridView<'grid>) -> Result<()>>(
            raw: *const proj_sys::GometryProjGridCell,
            data: *mut c_void,
        ) -> i32 {
            // SAFETY: the initialized support and state borrow this call only.
            let state = unsafe { &mut *data.cast::<Visitor<F>>() };
            state.call(|visit| {
                // SAFETY: the synchronous native walker passes the address of an
                // initialized support descriptor; the visitor cannot retain the borrow.
                visit(GridView::Support(NativeGridSupport(unsafe { &*raw })))
            })
        }
        let mut state = Visitor::new(visit);
        // SAFETY: no execution or stage replacement can overlap these shorter
        // borrows; window/state and the enclosing native stage remain live.
        let status = unsafe {
            proj_sys::gometry_proj_visit_grid(
                self.raw.stage,
                phase.native(),
                window.as_ptr(),
                Some(node::<F>),
                Some(cell::<F>),
                std::ptr::from_mut(&mut state).cast(),
            )
        };
        state.finish(status)
    }
}

/// Hierarchy metadata or effective selected interpolation support.
pub(crate) enum GridView<'grid> {
    Node(NativeGridNode<'grid>),
    Support(NativeGridSupport<'grid>),
}

pub(crate) struct NativeGridNode<'grid>(&'grid proj_sys::GometryProjGridNode);
impl NativeGridNode<'_> {
    /// Actual full-world vertical pixel-wrap period in lookup longitude units.
    /// Other families retain their native one-turn selection behavior.
    pub(crate) fn longitude_period(&self) -> Option<f64> {
        (self.0.longitude_period > 0.0).then_some(self.0.longitude_period)
    }
    pub(crate) const fn dimensions(&self) -> [i32; 2] {
        [self.0.width, self.0.height]
    }
    /// West/south/east/north/resolution X/Y in native radians or projected units.
    pub(crate) const fn extent(&self) -> &[f64; 6] {
        &self.0.extent
    }
    pub(crate) const fn is_geographic(&self) -> bool {
        self.0.geographic != 0
    }
    pub(crate) const fn is_null(&self) -> bool {
        self.0.null_grid != 0
    }
}

/// Borrowed effective stencil. Missing sample bits do not imply a universal
/// rejection: vertical interpolation renormalizes valid weights.
pub(crate) struct NativeGridSupport<'grid>(&'grid proj_sys::GometryProjGridCell);

/// Native interpolation behavior; values are already in the reported bands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GridInterpolation {
    Outside,
    Null,
    Bilinear,
    Biquadratic,
    VerticalRenormalized,
    ThreeSampleBilinear,
}

/// Reader facts, independent of a family's missing-weight domain policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GridSupportStatus {
    Present,
    Outside,
    MissingSamples,
    ReadFailure,
}

/// Stopping rule of the native inverse, not a convergence/branch certificate.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum GridInverseRule {
    Unspecified,
    OneCorrection,
    FixedPoint {
        iterations: i32,
        tolerance: f64,
    },
    Vertical,
    CartesianResidual {
        iterations: i32,
        squared_tolerance: f64,
    },
    DeformationResidual {
        iterations: i32,
        tolerance: f64,
    },
}

impl NativeGridSupport<'_> {
    /// Native vertical wrap period in lookup longitude units; absent for
    /// nonperiodic support and families with only one-turn longitude handling.
    #[cfg(test)]
    pub(crate) fn longitude_period(&self) -> Option<f64> {
        (self.0.longitude_period > 0.0).then_some(self.0.longitude_period)
    }
    pub(crate) const fn region(&self) -> &[f64; 4] {
        &self.0.region
    }
    pub(crate) fn reader(&self) -> Option<i32> {
        (self.0.reader >= 0).then_some(self.0.reader)
    }
    pub(crate) const fn extent(&self) -> &[f64; 6] {
        &self.0.extent
    }
    /// Actual selected-reader node counts, independent of its stencil window.
    pub(crate) const fn raster_size(&self) -> &[i32; 2] {
        &self.0.raster_size
    }
    /// Bit0/bit1 distinguish open X/Y intervals from isolated boundary positions.
    pub(crate) const fn open_axes(&self) -> i32 {
        self.0.open_axes
    }
    /// Native H/V/Generic family (1/2/3); zero only for absent support.
    pub(crate) const fn family(&self) -> i32 {
        self.0.family
    }
    pub(crate) fn interpolation(&self) -> GridInterpolation {
        match self.0.interpolation {
            0 => GridInterpolation::Outside,
            1 => GridInterpolation::Null,
            2 => GridInterpolation::Bilinear,
            3 => GridInterpolation::Biquadratic,
            4 => GridInterpolation::VerticalRenormalized,
            5 => GridInterpolation::ThreeSampleBilinear,
            _ => unreachable!("pinned native interpolation domain"),
        }
    }
    pub(crate) fn status(&self) -> GridSupportStatus {
        match self.0.status {
            0 => GridSupportStatus::Present,
            1 => GridSupportStatus::Outside,
            2 => GridSupportStatus::MissingSamples,
            3 => GridSupportStatus::ReadFailure,
            _ => unreachable!("pinned native support status domain"),
        }
    }
    pub(crate) const fn is_geographic(&self) -> bool {
        self.0.geographic != 0
    }
    pub(crate) const fn indices(&self) -> &[i32; 4] {
        &self.0.indices
    }
    #[cfg(test)]
    pub(crate) const fn node_indices(&self) -> &[i32; 18] {
        &self.0.node_indices
    }
    pub(crate) const fn bands(&self) -> &[i32; 3] {
        &self.0.bands
    }
    pub(crate) const fn scale(&self) -> &[f64; 3] {
        &self.0.scale
    }
    pub(crate) const fn values(&self) -> &[f32; 27] {
        &self.0.values
    }
    #[cfg(test)]
    pub(crate) const fn valid_samples(&self) -> u32 {
        self.0.valid
    }
    /// Native inverse mode, iteration count and stopping tolerance.
    pub(crate) fn inverse_rule(&self) -> GridInverseRule {
        match self.0.inverse_mode {
            0 => GridInverseRule::Unspecified,
            1 => GridInverseRule::OneCorrection,
            2 => GridInverseRule::FixedPoint {
                iterations: self.0.inverse_iterations,
                tolerance: self.0.inverse_tolerance,
            },
            3 => GridInverseRule::Vertical,
            4 => GridInverseRule::CartesianResidual {
                iterations: self.0.inverse_iterations,
                squared_tolerance: self.0.inverse_tolerance,
            },
            5 => GridInverseRule::DeformationResidual {
                iterations: self.0.inverse_iterations,
                tolerance: self.0.inverse_tolerance,
            },
            _ => unreachable!("pinned native inverse domain"),
        }
    }
}

impl TransformRequest<'_> {
    /// Read the native fallback predicate on this SAME held operation.
    ///
    /// Dependency-set emptiness follows native's own predicate; this is not
    /// availability, no-resource safety, successful execution or domain admission.
    pub(crate) fn dispatcher_fallback(&self) -> Result<Option<DispatcherFallback>> {
        let RequestBackend::Native { pipeline, .. } = &self.backend else {
            return Ok(Some(DispatcherFallback::Fixed));
        };
        let pipeline = pipeline.borrow();
        let mut raw = std::mem::MaybeUninit::<proj_sys::GometryProjDispatcherFallback>::uninit();
        // SAFETY: the held pipeline loan retains its thread-bound root and
        // excludes execution; raw is writable for one complete scalar descriptor.
        let status = unsafe {
            proj_sys::gometry_proj_dispatcher_fallback(
                pipeline.transform.as_ptr(),
                raw.as_mut_ptr(),
            )
        };
        match status {
            0 => return Ok(None),
            1 => {},
            _ => {
                return Err(GeometryErrorKind::projection(
                    "native dispatcher-fallback inspection failed",
                ));
            },
        }
        // SAFETY: success initializes every field before returning.
        let raw = unsafe { raw.assume_init() };
        Ok(Some(match raw.kind {
            0 => DispatcherFallback::Fixed,
            1 => DispatcherFallback::Absent,
            2 if raw.candidate >= 0 => DispatcherFallback::Candidate {
                ordinal: raw.candidate,
            },
            _ => {
                return Err(GeometryErrorKind::projection(
                    "invalid native fallback descriptor",
                ));
            },
        }))
    }

    /// Inspect actual stages without choosing or opening an adaptive candidate.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "the exclusive request loan prevents another execution while the FFI visitor reads live native stage state"
    )]
    pub(crate) fn visit_stages<F: for<'visit> FnMut(&mut NativeStage<'visit>) -> Result<()>>(
        &mut self,
        direction: ProjDirection,
        visit: F,
    ) -> Result<InspectionOutcome> {
        unsafe extern "C" fn capture<F: for<'v> FnMut(&mut NativeStage<'v>) -> Result<()>>(
            raw: *const proj_sys::GometryProjStage,
            data: *mut c_void,
        ) -> i32 {
            // SAFETY: state and native descriptor borrow the enclosing call.
            let state = unsafe { &mut *data.cast::<Visitor<F>>() };
            state.call(|visit| {
                visit(&mut NativeStage {
                    // SAFETY: native `emit` passes its initialized stack descriptor by
                    // address and waits for the visitor, which cannot retain the borrow.
                    raw: unsafe { &*raw },
                    _pipeline: std::marker::PhantomData,
                })
            })
        }

        let RequestBackend::Native { pipeline, .. } = &self.backend else {
            return Ok(InspectionOutcome::LocalExecutor);
        };
        let mut state = Visitor::new(visit);
        let pipeline = pipeline.borrow();
        // SAFETY: the held cache borrow owns PJ/context through this call and
        // callbacks cannot execute or retain a native view.
        let status = unsafe {
            proj_sys::gometry_proj_visit_stages(
                pipeline.transform.as_ptr(),
                direction.to_proj(),
                Some(capture::<F>),
                std::ptr::from_mut(&mut state).cast(),
            )
        };
        state.finish(status)
    }

    pub(crate) fn grid_revision(&self) -> GridRevision {
        match &self.backend {
            RequestBackend::Local(_) => GridRevision(0),
            RequestBackend::Native { pipeline, .. } => pipeline.grid_revision(),
        }
    }
}

enum CallbackOutcome {
    Ready,
    Failed(Error),
    Panicked(Box<dyn Any + Send>),
}

struct Visitor<F> {
    visit: F,
    outcome: CallbackOutcome,
}
impl<F> Visitor<F> {
    const fn new(visit: F) -> Self {
        Self {
            visit,
            outcome: CallbackOutcome::Ready,
        }
    }
    fn call(&mut self, invoke: impl FnOnce(&mut F) -> Result<()>) -> i32 {
        if !matches!(self.outcome, CallbackOutcome::Ready) {
            return 0;
        }
        match catch_unwind(AssertUnwindSafe(|| invoke(&mut self.visit))) {
            Ok(Ok(())) => 1,
            Ok(Err(error)) => {
                self.outcome = CallbackOutcome::Failed(error);
                0
            },
            Err(panic) => {
                self.outcome = CallbackOutcome::Panicked(panic);
                0
            },
        }
    }
    fn finish(self, status: i32) -> Result<InspectionOutcome> {
        match self.outcome {
            CallbackOutcome::Failed(error) => return Err(error),
            CallbackOutcome::Panicked(panic) => resume_unwind(panic),
            CallbackOutcome::Ready => {},
        }
        Ok(match status {
            0 | 1 => InspectionOutcome::Complete,
            -2 => InspectionOutcome::DeferredGrid,
            -3 => InspectionOutcome::NotGrid,
            -4 => InspectionOutcome::ResourceChanged,
            -5 => InspectionOutcome::AbsentPhase,
            _ => {
                return Err(GeometryErrorKind::projection(
                    "native stage/grid inspection failed",
                ));
            },
        })
    }
}

const unsafe fn optional_text<'a>(text: *const c_char) -> Option<&'a CStr> {
    if text.is_null() {
        None
    } else {
        // SAFETY: caller lends terminated text for the returned borrow.
        Some(unsafe { CStr::from_ptr(text) })
    }
}
