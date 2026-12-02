//! Canonical spherical noding with consumer-owned coordinate encoding.
//!
//! Construction encodes and re-admits every generated site before establishing
//! semantic incidence. Source fragments, endpoint images and winding evaluations
//! belong to the immutable native owner; computational subdivision is external.
//! Calls and callbacks are
//! synchronous; errors and panics return to Rust after native cleanup.

use std::ffi::{c_char, c_int, c_void};

mod direct_ops;
mod owners;
mod selected_query;
pub use direct_ops::{
    DirectBooleanOp, DirectBooleanResult, DirectOutcome, DirectPointIndex, DirectShapeInput,
    DirectVertex,
};
pub use owners::{ConstructionGraph, PublicationError};
pub use selected_query::{
    QueryRelation, RectangleCandidateClass, SelectedContact, SelectedContactFeature, SelectedQuery,
    WindowContact, WindowContactSite,
};

/// Angular coordinates paired with the ray admitted from those actual values.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Site {
    /// Longitude/latitude in the consumer's native coordinate frame.
    pub coordinates: [f64; 2],
    /// Approximately unit normal-sphere direction, without renormalization.
    pub ray: [f64; 3],
}

/// One original or source-conditioned directed fragment.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Arc {
    /// Admitted non-antipodal endpoint sites.
    pub endpoints: [Site; 2],
}

/// Directed graph vertex indices, including degenerate pairs.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Edge {
    /// Indices in the graph's site and ray buffers.
    pub endpoints: [u32; 2],
}

/// A homogeneous normal-sphere direction.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Ray {
    /// Actual components used for all geometric predicates.
    pub coordinates: [f64; 3],
}

/// A read-only winding germ, excluded from semantic noding and publication.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct WindingProbe {
    /// Approximately unit direction at which the germ is evaluated.
    pub vertex: Ray,
    /// Approximately unit distinct non-antipodal direction defining departure.
    pub departure: Ray,
}

/// Winding origin of one closed directed input current.
#[derive(Clone, Copy, Debug)]
pub enum RingWinding {
    /// The encoded loop itself supplies its semi-open left interior.
    Encoded,
    /// Original mathematics has normalized the encoded input at this reference.
    ///
    /// `reference` is a finite approximately unit ray off the encoded input
    /// edges. `value` is integer winding there, including
    /// original-to-encoded motion. Native construction transports this same
    /// current from that ray.
    Seeded {
        /// Off-input approximately unit reference.
        reference: [f64; 3],
        /// Normalized encoded-input winding at `reference`.
        value: i64,
    },
}

/// One closed ring's half-open input-fragment interval and winding origin.
#[derive(Clone, Copy, Debug)]
pub struct RingRange {
    /// In-bounds disjoint range in the input arc slice.
    pub fragments: [usize; 2],
    /// Actual encoded geometry or an original-normalized input current.
    pub winding: RingWinding,
}

/// Initialized C representation, owned only for the synchronous foreign call.
#[repr(C)]
pub(crate) struct RawRingRange {
    fragments: [usize; 2],
    reference: [f64; 3],
    winding: i64,
    seeded: c_int,
}

const _: () = {
    let reference = size_of::<[usize; 2]>();
    let winding = reference + size_of::<[f64; 3]>();
    let seeded = winding + size_of::<i64>();
    let payload = seeded + size_of::<c_int>();
    assert!(
        size_of::<RawRingRange>() == payload.next_multiple_of(std::mem::align_of::<RawRingRange>())
    );
    assert!(std::mem::offset_of!(RawRingRange, reference) == reference);
    assert!(std::mem::offset_of!(RawRingRange, winding) == winding);
    assert!(std::mem::offset_of!(RawRingRange, seeded) == seeded);
};

impl From<RingRange> for RawRingRange {
    fn from(ring: RingRange) -> Self {
        let (reference, winding, seeded) = match ring.winding {
            RingWinding::Encoded => ([0.0; 3], 0, 0),
            RingWinding::Seeded { reference, value } => (reference, value, 1),
        };
        Self {
            fragments: ring.fragments,
            reference,
            winding,
            seeded,
        }
    }
}

/// Opaque native owner. Only its constructor and destructor manage its storage.
#[repr(C)]
#[expect(
    missing_copy_implementations,
    reason = "opaque native pointer target, not a copyable value"
)]
pub struct Construction {
    _private: [u8; 0],
}

/// Encode three input ray components into one initialized site.
///
/// Called synchronously on the constructing thread; return nonzero without
/// initializing output on failure. Unwinding across this ABI is forbidden.
pub type Publish = unsafe extern "C" fn(*mut c_void, *const f64, *mut Site) -> c_int;

unsafe extern "C" {
    /// Construct one canonical graph from borrowed admitted inputs.
    ///
    /// Endpoints and callback results are finite approximately unit rays paired
    /// with actual consumer coordinates; pairs are non-antipodal. Ring ranges
    /// are disjoint, in bounds and form closed directed paths. Encoded generated
    /// directions stay within the native snap radius of the callback input.
    /// Computational cuts and winding probes are not noder inputs. Probe directions
    /// are finite approximately unit rays with distinct non-antipodal departures.
    /// Inputs, probes and callback context remain borrowed until return.
    /// A nonnull owner is returned even on error.
    /// Allocation exhaustion is process-fatal.
    pub(crate) fn gometry_spherical_construct(
        arcs: *const Arc,
        count: usize,
        rings: *const RawRingRange,
        ring_count: usize,
        probes: *const WindingProbe,
        probe_count: usize,
        publish: Publish,
        context: *mut c_void,
    ) -> *mut Construction;
    /// Destroy the sole native owner after all borrowed views end.
    pub fn gometry_spherical_construction_drop(graph: *mut Construction);
    /// Borrow diagnostic bytes; zero length means success.
    pub fn gometry_spherical_construction_error(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const c_char;
    /// Borrow canonical semantic angular sites.
    pub fn gometry_spherical_construction_sites(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const Site;
    /// Borrow actual canonical rays in site order.
    pub fn gometry_spherical_construction_rays(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const Ray;
    /// Borrow directed occurrences; duplicates and collapsed inputs survive.
    pub fn gometry_spherical_construction_edges(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const Edge;
    /// Borrow provenance CSR offsets, one more than the occurrence count.
    pub fn gometry_spherical_construction_offsets(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const usize;
    /// Borrow original fragment IDs grouped by directed occurrence.
    pub fn gometry_spherical_construction_sources(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const u32;
    /// Borrow actual endpoint images aligned with the original input arcs.
    pub fn gometry_spherical_construction_input_endpoints(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const Edge;
    /// Borrow the semantic reference, or the initialized +X value for no inputs.
    pub fn gometry_spherical_construction_reference(graph: *const Construction) -> *const Ray;
    /// Borrow ring-local windings corrected for construction at the reference.
    pub fn gometry_spherical_construction_windings(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const i64;
    /// Borrow original-ring winding rows in supplied read-only probe order.
    pub fn gometry_spherical_construction_probe_windings(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const i64;
    /// Borrow validity flags for the encoded directed rings (one byte each).
    /// Consecutive constant fragments do not create additional ring vertices.
    pub fn gometry_spherical_construction_ring_validity(
        graph: *const Construction,
        count: *mut usize,
    ) -> *const u8;
}
