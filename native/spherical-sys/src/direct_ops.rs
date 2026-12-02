//! Safe Rust bindings for direct S2 point-in-region indexing and Boolean overlays.

use std::ffi::c_int;
use std::ptr::NonNull;

use crate::{Ray, Site};

/// Flat borrowed description of one operand's admitted spherical geometry.
#[repr(C)]
struct RawDirectInput {
    loop_sites: *const Site,
    loop_site_count: usize,
    loop_offsets: *const usize,
    loop_offset_count: usize,
    polygon_offsets: *const usize,
    polygon_offset_count: usize,
    is_full: u8,
    line_sites: *const Site,
    line_site_count: usize,
    line_offsets: *const usize,
    line_offset_count: usize,
    line_boundaries: *const Ray,
    line_boundary_count: usize,
    points: *const Site,
    point_count: usize,
}

/// Emitted vertex from a direct S2 Boolean operation.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct DirectVertex {
    /// Exact authored `[lon, lat]` when `has_coordinates != 0`.
    pub coordinates: [f64; 2],
    /// Unit normal-sphere ray direction.
    pub ray: [f64; 3],
    /// Nonzero when `coordinates` holds an exact retained input coordinate pair.
    pub has_coordinates: u8,
}

/// Borrowed slice bundle describing one spherical operand.
#[derive(Clone, Copy, Debug, Default)]
pub struct DirectShapeInput<'a> {
    /// Flattened polygon loop sites (interior on left).
    pub loop_sites: &'a [Site],
    /// CSR offsets into `loop_sites` (empty or `loop_count + 1`).
    pub loop_offsets: &'a [usize],
    /// CSR offsets into loops per polygon (empty or `polygon_count + 1`).
    pub polygon_offsets: &'a [usize],
    /// Whether this operand is the full sphere.
    pub is_full: bool,
    /// Flattened polyline sites.
    pub line_sites: &'a [Site],
    /// CSR offsets into `line_sites` (empty or `line_count + 1`).
    pub line_offsets: &'a [usize],
    /// Odd-degree polyline endpoint rays for point-location boundary detection.
    pub line_boundaries: &'a [Ray],
    /// Standalone point sites.
    pub points: &'a [Site],
}

impl DirectShapeInput<'_> {
    fn as_raw(&self) -> RawDirectInput {
        RawDirectInput {
            loop_sites: self.loop_sites.as_ptr(),
            loop_site_count: self.loop_sites.len(),
            loop_offsets: self.loop_offsets.as_ptr(),
            loop_offset_count: self.loop_offsets.len(),
            polygon_offsets: self.polygon_offsets.as_ptr(),
            polygon_offset_count: self.polygon_offsets.len(),
            is_full: u8::from(self.is_full),
            line_sites: self.line_sites.as_ptr(),
            line_site_count: self.line_sites.len(),
            line_offsets: self.line_offsets.as_ptr(),
            line_offset_count: self.line_offsets.len(),
            line_boundaries: self.line_boundaries.as_ptr(),
            line_boundary_count: self.line_boundaries.len(),
            points: self.points.as_ptr(),
            point_count: self.points.len(),
        }
    }
}

/// Supported binary Boolean operations on the sphere.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DirectBooleanOp {
    /// Closed intersection of two operands.
    Intersection = 0,
    /// Closed union of two operands.
    Union = 1,
    /// Closed difference (`left \ right`).
    Difference = 2,
    /// Closed symmetric difference.
    SymmetricDifference = 3,
}

/// Outcome of attempting a direct S2 build or Boolean operation.
#[derive(Debug)]
pub enum DirectOutcome<T> {
    /// Operation completed cleanly.
    Ready(T),
    /// Input had self-intersections, overlaps, or an S2 degeneracy requiring fallback.
    Fallback,
}

#[repr(C)]
struct RawPointIndex {
    _private: [u8; 0],
}

#[repr(C)]
struct RawBooleanResult {
    _private: [u8; 0],
}

unsafe extern "C" {
    fn gometry_spherical_point_index_build(
        input: *const RawDirectInput,
        status: *mut c_int,
    ) -> *mut RawPointIndex;
    fn gometry_spherical_point_index_drop(index: *mut RawPointIndex);
    fn gometry_spherical_point_index_heap_bytes(index: *const RawPointIndex) -> usize;
    fn gometry_spherical_point_index_locate_batch(
        index: *const RawPointIndex,
        rays: *const Ray,
        count: usize,
        out_locations: *mut u8,
    );

    fn gometry_spherical_boolean_op(
        op: u8,
        left: *const RawDirectInput,
        right: *const RawDirectInput,
        status: *mut c_int,
    ) -> *mut RawBooleanResult;
    fn gometry_spherical_boolean_result_drop(result: *mut RawBooleanResult);
    fn gometry_spherical_boolean_result_is_full(result: *const RawBooleanResult) -> u8;
    fn gometry_spherical_boolean_result_vertices(
        result: *const RawBooleanResult,
        count: *mut usize,
    ) -> *const DirectVertex;
    fn gometry_spherical_boolean_result_ring_offsets(
        result: *const RawBooleanResult,
        count: *mut usize,
    ) -> *const usize;
    fn gometry_spherical_boolean_result_polygon_offsets(
        result: *const RawBooleanResult,
        count: *mut usize,
    ) -> *const usize;
    fn gometry_spherical_boolean_result_line_offsets(
        result: *const RawBooleanResult,
        count: *mut usize,
    ) -> *const usize;
    fn gometry_spherical_boolean_result_points_start(result: *const RawBooleanResult) -> usize;
}

/// Immutable, thread-safe S2 shape index for batched spherical point-in-region queries.
///
/// The underlying `MutableS2ShapeIndex` is fully built via `ForceBuild()` before
/// publication and never mutated afterward; every query uses a stack-local iterator.
pub struct DirectPointIndex {
    owner: NonNull<RawPointIndex>,
}

// SAFETY: `DirectPointIndex` freezes its `MutableS2ShapeIndex` via `ForceBuild()`
// before returning from `build` and exposes only read-only queries using stack-local
// iterators; no shared mutable state is touched after construction.
unsafe impl Send for DirectPointIndex {}
// SAFETY: Concurrent `locate_batch` calls read only immutable index tables and
// write only to caller-owned output slices.
unsafe impl Sync for DirectPointIndex {}

impl Drop for DirectPointIndex {
    fn drop(&mut self) {
        // SAFETY: `self.owner` was allocated by `gometry_spherical_point_index_build`
        // and is uniquely owned by this wrapper.
        unsafe {
            gometry_spherical_point_index_drop(self.owner.as_ptr());
        }
    }
}

impl DirectPointIndex {
    /// Build an immutable S2 index over the admitted spherical input.
    ///
    /// # Safety
    /// All input rays must be finite approximately unit directions forming
    /// non-antipodal edges, and CSR offsets must be monotonic and in bounds.
    pub unsafe fn build(input: DirectShapeInput<'_>) -> Result<DirectOutcome<Self>, &'static str> {
        let raw = input.as_raw();
        let mut status: c_int = 2;
        // SAFETY: `raw` borrows valid slices for the duration of this synchronous call.
        let ptr = unsafe { gometry_spherical_point_index_build(&raw const raw, &raw mut status) };
        match status {
            0 => NonNull::new(ptr)
                .map(|owner| DirectOutcome::Ready(Self { owner }))
                .ok_or("native spherical point index returned null on success"),
            1 => Ok(DirectOutcome::Fallback),
            _ => Err("native spherical point index build failed"),
        }
    }

    /// Approximate native heap bytes retained by this index.
    pub fn heap_bytes(&self) -> usize {
        // SAFETY: `self.owner` is a live immutable `RawPointIndex`.
        unsafe { gometry_spherical_point_index_heap_bytes(self.owner.as_ptr()) }
    }

    /// Classify a batch of unit rays into `0 = Exterior`, `1 = Boundary`, `2 = Interior`.
    ///
    /// # Safety
    /// Every ray in `rays` must be a finite approximately unit direction.
    pub unsafe fn locate_batch(&self, rays: &[Ray], out: &mut [u8]) {
        assert_eq!(rays.len(), out.len(), "rays and output lengths must match");
        if rays.is_empty() {
            return;
        }
        // SAFETY: `self.owner` is immutable and thread-safe; `rays` and `out`
        // have matching lengths and remain valid for this synchronous call.
        unsafe {
            gometry_spherical_point_index_locate_batch(
                self.owner.as_ptr(),
                rays.as_ptr(),
                rays.len(),
                out.as_mut_ptr(),
            );
        }
    }
}

/// Owned result of a direct S2 binary Boolean operation.
pub struct DirectBooleanResult {
    owner: NonNull<RawBooleanResult>,
}

// SAFETY: `DirectBooleanResult` owns immutable output buffers with no thread affinity.
unsafe impl Send for DirectBooleanResult {}
// SAFETY: All accessors return shared read-only slices into immutable buffers.
unsafe impl Sync for DirectBooleanResult {}

impl Drop for DirectBooleanResult {
    fn drop(&mut self) {
        // SAFETY: `self.owner` was allocated by `gometry_spherical_boolean_op`.
        unsafe {
            gometry_spherical_boolean_result_drop(self.owner.as_ptr());
        }
    }
}

impl DirectBooleanResult {
    /// Execute a direct binary S2 Boolean operation on two admitted spherical inputs.
    ///
    /// # Safety
    /// All input rays must be finite approximately unit directions forming
    /// non-antipodal edges, and CSR offsets must be monotonic and in bounds.
    pub unsafe fn execute(
        op: DirectBooleanOp,
        left: DirectShapeInput<'_>,
        right: DirectShapeInput<'_>,
    ) -> Result<DirectOutcome<Self>, &'static str> {
        let raw_left = left.as_raw();
        let raw_right = right.as_raw();
        let mut status: c_int = 2;
        // SAFETY: `raw_left` and `raw_right` borrow valid slices synchronously.
        let ptr = unsafe {
            gometry_spherical_boolean_op(
                op as u8,
                &raw const raw_left,
                &raw const raw_right,
                &raw mut status,
            )
        };
        match status {
            0 => NonNull::new(ptr)
                .map(|owner| DirectOutcome::Ready(Self { owner }))
                .ok_or("native spherical boolean op returned null on success"),
            1 => Ok(DirectOutcome::Fallback),
            _ => Err("native spherical boolean op failed"),
        }
    }

    /// Whether the result is the full sphere.
    pub fn is_full(&self) -> bool {
        // SAFETY: `self.owner` is live.
        unsafe { gometry_spherical_boolean_result_is_full(self.owner.as_ptr()) != 0 }
    }

    /// Flat vertex buffer shared by polygons, polylines, and residual points.
    pub fn vertices(&self) -> &[DirectVertex] {
        let mut count = 0_usize;
        // SAFETY: `self.owner` is live and owns the returned buffer for `&self`.
        let ptr = unsafe {
            gometry_spherical_boolean_result_vertices(self.owner.as_ptr(), &raw mut count)
        };
        if count == 0 {
            &[]
        } else {
            // SAFETY: Non-empty C++ vector data pointer is valid and aligned for `count` elements.
            unsafe { std::slice::from_raw_parts(ptr, count) }
        }
    }

    /// Ring CSR offsets into [`Self::vertices`].
    pub fn ring_offsets(&self) -> &[usize] {
        let mut count = 0_usize;
        // SAFETY: `self.owner` is live and owns the returned buffer for `&self`.
        let ptr = unsafe {
            gometry_spherical_boolean_result_ring_offsets(self.owner.as_ptr(), &raw mut count)
        };
        if count == 0 {
            &[]
        } else {
            // SAFETY: Non-empty C++ vector data pointer is valid for `count` elements.
            unsafe { std::slice::from_raw_parts(ptr, count) }
        }
    }

    /// Polygon CSR offsets into rings (first ring of each polygon is shell, rest are holes).
    pub fn polygon_offsets(&self) -> &[usize] {
        let mut count = 0_usize;
        // SAFETY: `self.owner` is live and owns the returned buffer for `&self`.
        let ptr = unsafe {
            gometry_spherical_boolean_result_polygon_offsets(self.owner.as_ptr(), &raw mut count)
        };
        if count == 0 {
            &[]
        } else {
            // SAFETY: Non-empty C++ vector data pointer is valid for `count` elements.
            unsafe { std::slice::from_raw_parts(ptr, count) }
        }
    }

    /// Polyline CSR offsets into [`Self::vertices`].
    pub fn line_offsets(&self) -> &[usize] {
        let mut count = 0_usize;
        // SAFETY: `self.owner` is live and owns the returned buffer for `&self`.
        let ptr = unsafe {
            gometry_spherical_boolean_result_line_offsets(self.owner.as_ptr(), &raw mut count)
        };
        if count == 0 {
            &[]
        } else {
            // SAFETY: Non-empty C++ vector data pointer is valid for `count` elements.
            unsafe { std::slice::from_raw_parts(ptr, count) }
        }
    }

    /// Starting index in [`Self::vertices`] of deduplicated residual points.
    pub fn points_start(&self) -> usize {
        // SAFETY: `self.owner` is live.
        unsafe { gometry_spherical_boolean_result_points_start(self.owner.as_ptr()) }
    }
}
