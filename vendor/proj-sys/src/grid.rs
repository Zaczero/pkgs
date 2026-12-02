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
    /// Execute the ordinary adaptive map with call-scoped stage observations.
    ///
    /// Candidate selection, grid retries and warnings remain owned by PROJ.
    /// Events include failed candidates and do not admit an intervening continuum.
    /// Null callbacks disable their observations. A non-null `candidate` receives
    /// the native alternative ordinal, or -1 for a nonadaptive executor. PROJ's
    /// fixed-operation last-used-operation dummy is not an alternative ordinal.
    ///
    /// # Safety
    /// Coordinate pointers, strides and lengths satisfy `proj_trans_generic`.
    /// The operation and its context stay live and exclusively used on their
    /// owning thread for the call. Callback state and `data` stay live until
    /// return. A non-null `candidate` points to writable `c_int` storage.
    /// Callbacks must not unwind, retain native pointers, reconfigure or destroy
    /// the operation, or run another transform on its context.
    pub fn gometry_proj_trans_generic_staged(
        operation: *mut PJ,
        direction: PJ_DIRECTION,
        x: *mut f64,
        sx: usize,
        nx: usize,
        y: *mut f64,
        sy: usize,
        ny: usize,
        z: *mut f64,
        sz: usize,
        nz: usize,
        t: *mut f64,
        st: usize,
        nt: usize,
        candidate: *mut c_int,
        stages: StageObserver,
        data: *mut c_void,
    ) -> usize;
}
