#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![doc(html_logo_url = "https://raw.githubusercontent.com/georust/meta/master/logo/logo.png")]
//! # Low-level bindings for PROJ v9.9.x
//!
//! **This is a
//! [`*-sys`](https://doc.rust-lang.org/cargo/reference/build-scripts.html#-sys-packages)
//! crate; you shouldn't use its API directly.** See the
//! [`proj`](https://github.com/georust/proj) crate for general use.
//!
//! A guide to the functions can be found here:
//! <https://proj.org/development/reference/functions.html>.
//!
//! By default, the crate will search for an acceptable existing `libproj`
//! installation on your system using
//! [pkg-config](https://www.freedesktop.org/wiki/Software/pkg-config/).
//!
//! If an acceptable installation is not found, proj-sys will attempt to build
//! libproj from source bundled in the crate.
//!
//! ## Features
//!
//! `bundled_proj` - forces building libproj from source even if an acceptable
//! version could be found on your system. It also enables bundled SQLite and
//! builds `libproj` **without** its native network functionality; you will
//! have to implement your own set of callbacks if you wish to make use of them
//! (see the [`proj`](https://crates.io/crates/proj) crate for an example).
//!
//! The `tiff` feature links the path dependency's statically bundled libtiff and
//! zlib. It does not use system libtiff or fetch source or transformation grids
//! from the network.

#[cfg(bundled_build)]
extern crate libsqlite3_sys;
#[cfg(bundled_build)]
extern crate link_cplusplus;

#[cfg(bundled_build)]
mod grid;
#[cfg(bundled_build)]
pub use grid::*;

#[cfg(all(not(feature = "nobuild"), feature = "buildtime_bindgen"))]
include!(concat!(env!("OUT_DIR"), "/bindings.rs"));

#[cfg(all(not(feature = "buildtime_bindgen"), not(target_arch = "wasm32")))]
include!("bundled_bindings.rs");

#[cfg(all(not(feature = "buildtime_bindgen"), target_arch = "wasm32"))]
include!("bundled_bindings_wasm32.rs");

#[cfg(bundled_build)]
unsafe extern "C" {
    /// Create a fresh context with the bundled PROJ defaults.
    ///
    /// This private entry point is available only for the bundled build. It
    /// intentionally bypasses PROJ's process default context.
    ///
    /// # Safety
    ///
    /// The returned pointer is uniquely owned when non-null and must be
    /// released with `proj_context_destroy` exactly once.
    pub fn gometry_proj_context_create() -> *mut PJ_CONTEXT;
    /// Release pooled database handles; live contexts retain their shared owners.
    pub safe fn gometry_proj_clear_database_cache();
    /// Enable the immutable default angular-unit policy for this fresh context.
    ///
    /// This must be called before resolving a CRS-to-CRS operation. Contexts
    /// used for metadata and literal operation definitions leave it disabled.
    ///
    /// # Safety
    ///
    /// `context` is a live context created by this crate and is used only on
    /// its creating thread.
    pub fn gometry_proj_context_enable_default_angular_units(
        context: *mut PJ_CONTEXT,
    ) -> std::ffi::c_int;
    /// Open native grid headers on this context without executing coordinates.
    ///
    /// Returns 1 for readable grid metadata, 0 for absent/invalid grid headers,
    /// and -1 for a native exception or invalid argument. Ordinary results
    /// preserve the context's previous error; -1 sets its native error.
    /// Generic GeoTIFF and the native legacy horizontal/vertical grid formats
    /// use their existing readers. This does not qualify a coordinate, channel
    /// interpretation, raster sample or dependent model resource.
    ///
    /// # Safety
    ///
    /// `context` is live on its creating thread, and `name` is a live
    /// NUL-terminated filename for this synchronous call. No pointer or reader
    /// ownership escapes the call.
    pub fn gometry_proj_grid_is_readable(
        context: *mut PJ_CONTEXT,
        name: *const std::ffi::c_char,
    ) -> std::ffi::c_int;
    /// Bind the original endpoint prime-meridian phase to a normalized no-op PJ.
    ///
    /// # Safety
    ///
    /// All PJ arguments are live on `context`'s creating thread. `operation`
    /// is uniquely owned and remains so after the metadata bind.
    pub fn gometry_proj_configure_default_noop_phase(
        context: *mut PJ_CONTEXT,
        operation: *mut PJ,
        source_crs: *const PJ,
        target_crs: *const PJ,
    );
    /// Check whether the last executed candidate performs the requested motion.
    ///
    /// Returns zero if no candidate was executed, its typed operation graph
    /// lacks a complete matching epoch transition, or inspection fails.
    /// A nonzero `inverse` checks the operation in reverse execution order;
    /// the epochs always follow the requested execution direction.
    ///
    /// # Safety
    ///
    /// `operation` is a live PROJ pipeline used only on its context's creating
    /// thread. Its last execution has completed before this synchronous read.
    pub fn gometry_proj_selected_point_motion(
        operation: *const PJ,
        source_epoch: f64,
        target_epoch: f64,
        inverse: std::ffi::c_int,
    ) -> std::ffi::c_int;
    /// Read the same epoch-transition predicate on one actual candidate root.
    /// This does not select, execute, discover resources or mutate native caches.
    ///
    /// # Safety
    ///
    /// `operation` must be live on its context's creating thread for this
    /// synchronous read, with no concurrent execution or destruction.
    pub fn gometry_proj_operation_point_motion(
        operation: *const PJ,
        source_epoch: f64,
        target_epoch: f64,
        inverse: std::ffi::c_int,
    ) -> std::ffi::c_int;
}

/// Resolve a conventional angular period for Rust admission and bundled PROJ.
#[unsafe(no_mangle)]
pub extern "C" fn gometry_proj_conventional_period(radians_per_unit: f64) -> f64 {
    if !radians_per_unit.is_finite() || radians_per_unit <= 0.0 {
        return 0.0;
    }
    let turns = std::f64::consts::TAU / radians_per_unit;
    if !turns.is_finite() || turns <= 0.0 {
        return 0.0;
    }
    let nearest = turns.round();
    if nearest > 0.0 && (turns - nearest).abs() <= 8.0 * f64::EPSILON * nearest.abs() {
        nearest
    } else {
        0.0
    }
}

/// The pinned PROJ and Rust CRS admission share this recognition rule.
pub fn gometry_conventional_period(radians_per_unit: f64) -> Option<f64> {
    let period = gometry_proj_conventional_period(radians_per_unit);
    (period > 0.0).then_some(period)
}

/// Set default angular semantics on a fresh, uniquely owned bundled context.
///
/// # Safety
///
/// `context` must be a live context created by this crate and used on its
/// creating thread.
pub unsafe fn gometry_enable_default_angular_units(context: *mut PJ_CONTEXT) -> bool {
    #[cfg(bundled_build)]
    {
        // SAFETY: caller owns this live context on the creating thread.
        unsafe { gometry_proj_context_enable_default_angular_units(context) != 0 }
    }

    #[cfg(not(bundled_build))]
    {
        let _ = context;
        false
    }
}
