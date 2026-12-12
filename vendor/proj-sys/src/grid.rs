//! Borrowed stage, hierarchy and stencil ABI of the pinned native executor.
//!
//! Every pointer in a view expires when its synchronous visitor returns.
//! Values may be copied; native identities never transfer ownership. The
//! calling operation/context must be exclusively used on its owning thread.

use std::ffi::{c_char, c_int, c_void};

use crate::{PJ, PJ_COORD, PJ_DIRECTION};

macro_rules! grid_abi {
    (scalar_wrapper_kinds { $($rule:ident = $value:literal,)* }
     $($name:ident { $($field:ident: $kind:ty,)* })*) => {
        /// Identifiers shared with the pinned native scalar-wrapper owner.
        pub mod scalar_wrapper_kind {
            $(
                #[doc = concat!("Native scalar-wrapper rule `", stringify!($rule), "`.")]
                pub const $rule: ::std::ffi::c_int = $value;
            )*
        }
        $(
            #[doc = "Borrowed pinned-executor view; layout comes from grid_abi.in."]
            #[repr(C)]
            #[derive(Clone, Copy)]
            pub struct $name { $(pub $field: $kind,)* }
        )*
    };
}
include!("../../../patches/proj/grid_abi.in");

pub type StageVisitor = Option<unsafe extern "C" fn(*const GometryProjStage, *mut c_void) -> c_int>;
pub type ParameterVisitor = Option<unsafe extern "C" fn(*const c_char, *mut c_void) -> c_int>;
pub type GridNodeVisitor =
    Option<unsafe extern "C" fn(*const GometryProjGridNode, *mut c_void) -> c_int>;
pub type GridCellVisitor =
    Option<unsafe extern "C" fn(*const GometryProjGridCell, *mut c_void) -> c_int>;
pub type StageObserver = Option<unsafe extern "C" fn(*const GometryProjStageSite, *mut c_void)>;

/// NO_OPERATION specifically due to a grid the selector found unavailable.
/// Private batch status only; never supplied to PROJ's public errno API.
pub const GOMETRY_PROJ_MISSING_GRID: c_int = -(crate::PROJ_ERR_COORD_TRANSFM_NO_OPERATION as c_int);

unsafe extern "C" {
    /// Evaluate copied Mercator scalar coefficients using the callback's pure body.
    ///
    /// Forward maps radians to the actual stage Y frame; inverse maps that Y
    /// to radians. The native a/ra, false origin, units and order are retained.
    /// Returns zero on success, otherwise the native mathematical error code.
    /// Internal inverse overflow preserves native pole saturation. No context,
    /// operation, reader, diagnostics or selection state is accessed.
    ///
    /// # Safety
    /// `out` is writable for one double for the duration of this call.
    pub fn gometry_proj_mercator_ordinate(
        profile: GometryProjMercator,
        direction: c_int,
        value: f64,
        out: *mut f64,
    ) -> c_int;
    /// Pure scalar arithmetic shared with the actual unit-conversion callback.
    ///
    /// The descriptor contains no borrowed names or native object pointers.
    pub safe fn gometry_proj_scalar_unit(
        unit: GometryProjScalarUnit,
        direction: c_int,
        value: f64,
    ) -> f64;
    /// Evaluate an owned scalar wrapper in native operation order and arithmetic.
    ///
    /// The descriptor contains no PJ/context or execution/selection state.
    /// Returns zero on success, otherwise its native scalar error.
    /// Provided rules use finite positive scales and a finite offset.
    ///
    /// # Safety
    /// A non-null `out` is writable for one double for the duration of this call.
    pub fn gometry_proj_scalar_wrapper(
        wrapper: GometryProjScalarWrapper,
        value: f64,
        out: *mut f64,
    ) -> c_int;
    /// Test a grid against the normalized geostationary inverse. Returns 1 on
    /// success, 0 on an unsupported operation, -1 on internal failure.
    ///
    /// # Safety
    /// The operation/context remain exclusively borrowed on their owning thread.
    /// `x` and `y` are readable for `width` and `height` doubles. `out` is a
    /// disjoint writable buffer for `width * height` bytes (0 or 1 on success).
    pub fn gometry_proj_geos_footprint(
        operation: *mut PJ,
        x: *const f64,
        width: usize,
        y: *const f64,
        height: usize,
        out: *mut u8,
    ) -> c_int;
    /// Visit the attached operation graph without selecting/opening candidates.
    ///
    /// # Safety
    /// The operation/context remain exclusively borrowed on their owning thread.
    /// Visitor state stays live and cannot unwind or transform on that context.
    pub fn gometry_proj_visit_stages(
        operation: *mut PJ,
        direction: PJ_DIRECTION,
        visitor: StageVisitor,
        data: *mut c_void,
    ) -> c_int;
    /// Borrow parameter spellings from the actual stage.
    ///
    /// # Safety
    /// `stage` is a live stage borrowed during the enclosing stage visitor.
    /// The parameter visitor cannot retain pointers, unwind or transform.
    pub fn gometry_proj_visit_parameters(
        stage: *const PJ,
        visitor: ParameterVisitor,
        data: *mut c_void,
    ) -> c_int;
    /// Visit actual opened readers over a finite ordered lookup-frame window.
    ///
    /// Returns complete/stopped (1/0), failure (-1), deferred (-2), nongrid
    /// (-3), replaced resources (-4), absent phase (-5), or missing native
    /// lookup capability (-6). Phase 0 is main; phase 1 auxiliary.
    ///
    /// # Safety
    /// Stage and callbacks borrow the enclosing stage visitor. The four window
    /// doubles and callback state stay live; callbacks cannot transform,
    /// reconfigure/destroy the operation, retain native pointers, or unwind.
    pub fn gometry_proj_visit_grid(
        stage: *const PJ,
        phase: c_int,
        window: *const f64,
        node: GridNodeVisitor,
        cell: GridCellVisitor,
        data: *mut c_void,
    ) -> c_int;
    /// Current reader-replacement revision, not a file-content version.
    ///
    /// # Safety
    /// The operation/context are live on their owning thread.
    pub fn gometry_proj_grid_revision(operation: *const PJ) -> u64;
    /// Pure effective instantiability-filter receipt of the actual adaptive root.
    ///
    /// Returns zero or one; fixed operations return zero. Reads neither candidate
    /// availability nor files and changes no native policy, diagnostics or cache.
    /// Compare only within the same held operation. This is not an availability
    /// version, reader revision, selected-candidate identity or admission proof.
    ///
    /// # Safety
    /// `operation` is live and exclusively used on its creating thread. Keep
    /// receipt comparisons within that same operation's execution borrow.
    pub fn gometry_proj_selection_policy_receipt(operation: *const PJ) -> c_int;
    /// Copy the actual dispatcher's first native fallback ordinal.
    ///
    /// Returns 1 with a fully initialized descriptor, 0 unavailable, or -1 error.
    /// This does not establish successful execution or resource availability.
    ///
    /// # Safety
    /// `operation` borrows the live thread-bound request; `out` is writable for
    /// one descriptor. No native owner may execute concurrently.
    pub fn gometry_proj_dispatcher_fallback(
        operation: *const PJ,
        out: *mut GometryProjDispatcherFallback,
    ) -> c_int;
    /// Copy a checked candidate's epoch override and input-time requirement.
    ///
    /// Returns 1 initialized, 0 for unavailable operation metadata, or -1 error.
    ///
    /// # Safety
    /// `operation` remains live through its native stage loan; `out` is writable
    /// for the complete descriptor and execution is excluded during inspection.
    pub fn gometry_proj_invocation_context(
        operation: *const PJ,
        out: *mut GometryProjInvocationContext,
    ) -> c_int;
    /// Read the actual phase activation, lookup relation and time policy.
    ///
    /// # Safety
    /// Stage borrows the enclosing stage visitor; `out` is writable for one
    /// complete view. No reader is opened or retained.
    pub fn gometry_proj_grid_phase(
        stage: *const PJ,
        phase: c_int,
        out: *mut GometryProjGridPhase,
    ) -> c_int;
    /// Lend resolved ordinary kernel parameters from the actual native owner.
    ///
    /// Coordinate-set active flags are 0/1 in X/Y/Z/T order. Active values
    /// overwrite identically in both directions; inactive values are ignored.
    ///
    /// # Safety
    /// Stage borrows the enclosing visitor, out is writable for a full view,
    /// and returned unit-name pointers cannot outlive that stage borrow.
    pub fn gometry_proj_kernel(stage: *const PJ, out: *mut GometryProjKernel) -> c_int;
    /// Read a resolved kernel-only geometric surface law without execution.
    ///
    /// Returns 1 initialized (kind zero means unavailable), or -1 error.
    ///
    /// # Safety
    /// The stage is borrowed from the live exclusive thread-bound visitor.
    /// `out` is writable for one complete scalar descriptor.
    pub fn gometry_proj_surface_kernel(
        stage: *const PJ,
        out: *mut GometryProjSurfaceKernel,
    ) -> c_int;
    /// Return the number of completed coordinates, stopping before the first
    /// fatal error, or `usize::MAX` for a native exception. `error` receives
    /// the corresponding status. If `valid` is present, write 1 on success,
    /// 0 and NaN in each non-broadcast lane on a domain miss. Observations
    /// include failed candidates; `candidate` receives the final ordinal or -1.
    ///
    /// # Safety
    /// The PJ is exclusively borrowed on its owner thread. X and Y (and Z
    /// and `valid` when non-null) are disjoint writable arrays of `count`
    /// elements. T is null with `nt=0`, or a disjoint writable lane of
    /// `nt` elements (1 or `count`). `error` and `candidate` are unique
    /// writable integers. All borrows live through this synchronous call.
    /// Callback state must stay live and callbacks must not unwind, re-enter
    /// the operation/context, or retain any native pointer.
    pub fn gometry_proj_trans_batch(
        operation: *mut PJ,
        direction: PJ_DIRECTION,
        count: usize,
        x: *mut f64,
        y: *mut f64,
        z: *mut f64,
        t: *mut f64,
        nt: usize,
        valid: *mut u8,
        error: *mut c_int,
        candidate: *mut c_int,
        stages: StageObserver,
        data: *mut c_void,
    ) -> usize;
}
