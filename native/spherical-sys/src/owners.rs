//! Frozen canonical graph ownership and synchronous callback containment.
//!
//! Construction and its callback run on the invoking thread. Once construction
//! returns, the result owns immutable native buffers that may be moved or shared.

use std::any::Any;
use std::ffi::{c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::ptr::NonNull;

use crate::{Arc, Construction, Edge, RawRingRange, Ray, RingRange, Site, WindingProbe};

/// Sole native owner of a canonical construction and all its immutable buffers.
///
/// No codec, callback context, builder, native query index or lazy mutable state
/// survives construction. Shared access only lends immutable result storage;
/// native query scratch belongs to separately constructed query owners.
#[derive(Debug)]
pub struct ConstructionGraph {
    owner: NonNull<Construction>,
}

// SAFETY: bridge.cc's GometrySphericalConstruction owns only vectors, an array,
// a string and scalar values. Its builder, snap function and Publications
// callback/context are destroyed before gometry_spherical_construct returns.
// The Rust owner exposes no mutation; native destruction only deletes this
// allocation, whose owned storage has no constructing-thread affinity.
unsafe impl Send for ConstructionGraph {}

// SAFETY: every construction getter accepts a const native owner and only reads
// size/data/reference fields. No getter fills a cache or retains a callback.
// Returned slices borrow self, so Drop cannot race their use through safe Rust.
// Mutable native query indexes are separate owners, not fields of this graph.
unsafe impl Sync for ConstructionGraph {}

/// Failure returned after native construction has released callback access.
#[derive(Debug)]
pub enum PublicationError<E> {
    /// Consumer encoding rejected a generated site.
    Codec(E),
    /// Native construction diagnostic.
    Native(Vec<u8>),
}

/// Deferred Rust failure; unwinding never crosses the C ABI.
enum CallbackFailure<E> {
    Error(E),
    Panic(Box<dyn Any + Send>),
}

/// Exclusively borrowed state for one synchronous native invocation.
struct PublicationState<F, E> {
    publish: F,
    failure: Option<CallbackFailure<E>>,
}

unsafe extern "C" fn publish<F, E>(
    context: *mut c_void,
    direction: *const f64,
    output: *mut Site,
) -> c_int
where
    F: FnMut([f64; 3]) -> Result<Site, E>,
{
    // SAFETY: construction exclusively lends this live state to callbacks on
    // its calling thread until return.
    let state = unsafe { &mut *context.cast::<PublicationState<F, E>>() };
    if state.failure.is_some() {
        return 1;
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: native code lends three initialized aligned components.
        let direction = unsafe { *direction.cast::<[f64; 3]>() };
        (state.publish)(direction)
    }));
    match result {
        Ok(Ok(site)) => {
            // SAFETY: the bridge lends writable space for exactly one Site.
            unsafe {
                output.write(site);
            }
            0
        },
        Ok(Err(error)) => {
            state.failure = Some(CallbackFailure::Error(error));
            1
        },
        Err(payload) => {
            state.failure = Some(CallbackFailure::Panic(payload));
            1
        },
    }
}

// Expand the owner-bound getter rather than exposing native pointer lifetimes.
macro_rules! buffers {
    ($( $(#[$doc:meta])* $name:ident : $item:ty => $getter:ident; )*) => {
        $(
            $(#[$doc])*
            pub fn $name(&self) -> &[$item] {
                let mut count = 0;
                // SAFETY: this live owner retains the immutable initialized
                // native vector throughout the returned self borrow.
                let data = unsafe { crate::$getter(self.owner.as_ptr(), &raw mut count) };
                // SAFETY: the pointer/count pair covers that one native vector.
                unsafe { borrowed(data, count) }
            }
        )*
    };
}

impl ConstructionGraph {
    /// Encode, re-admit and node source fragments once, before any selection.
    ///
    /// Native errors return diagnostic bytes; codec errors retain their type.
    /// A codec panic resumes after the foreign call returns and owner drops.
    /// The codec may capture thread-local state: it runs synchronously on this
    /// invoking thread and is not retained in the shareable returned result.
    ///
    /// # Safety
    /// Sites and successful codec results pair actual consumer coordinates with
    /// finite approximately unit rays. Input pairs are non-antipodal. Ring
    /// ranges are disjoint, in bounds and describe closed directed paths.
    /// Seeded winding references are finite approximately unit rays off their
    /// encoded ring edges, with normalized encoded winding at that reference.
    /// The codec moves a generated direction by at most the native construction
    /// radius (eight S2 intersection-error bounds). Computational chart cuts,
    /// poles and winding probes never participate in semantic noding.
    /// Probe directions are finite approximately unit rays; each departure is
    /// distinct and non-antipodal to its vertex.
    pub unsafe fn build<F, E>(
        arcs: &[Arc],
        rings: &[RingRange],
        probes: &[WindingProbe],
        publish_site: F,
    ) -> Result<Self, PublicationError<E>>
    where
        F: FnMut([f64; 3]) -> Result<Site, E>,
    {
        let rings = rings
            .iter()
            .copied()
            .map(RawRingRange::from)
            .collect::<Vec<_>>();
        let mut state = PublicationState {
            publish: publish_site,
            failure: None,
        };
        // SAFETY: caller establishes geometric admission; inputs and callback
        // context stay borrowed until this synchronous invocation returns.
        let owner = unsafe {
            crate::gometry_spherical_construct(
                arcs.as_ptr(),
                arcs.len(),
                rings.as_ptr(),
                rings.len(),
                probes.as_ptr(),
                probes.len(),
                publish::<F, E>,
                (&raw mut state).cast(),
            )
        };
        let graph = Self {
            owner: NonNull::new(owner).expect("native construction returns an owner"),
        };
        if let Some(failure) = state.failure {
            drop(graph);
            match failure {
                CallbackFailure::Error(error) => return Err(PublicationError::Codec(error)),
                CallbackFailure::Panic(payload) => resume_unwind(payload),
            }
        }
        let error = graph.error();
        if !error.is_empty() {
            return Err(PublicationError::Native(error.to_vec()));
        }
        Ok(graph)
    }

    buffers! {
        /// Semantic coordinates and their actual admitted rays.
        sites: Site => gometry_spherical_construction_sites;
        /// Actual directions in canonical site order.
        rays: Ray => gometry_spherical_construction_rays;
        /// Actual endpoint images aligned with original input fragments.
        input_endpoints: Edge => gometry_spherical_construction_input_endpoints;
        /// Directed semantic occurrences; computational structure is absent.
        edges: Edge => gometry_spherical_construction_edges;
        /// CSR source offsets aligned with directed output occurrences.
        offsets: usize => gometry_spherical_construction_offsets;
        /// Input fragment IDs grouped by output occurrence.
        sources: u32 => gometry_spherical_construction_sources;
        /// Original-ring windings at the encoded reference.
        reference_windings: i64 => gometry_spherical_construction_windings;
        /// Original-ring winding rows in the supplied probe order.
        /// These probes evaluate settled semantic geometry and never bend it.
        probe_windings: i64 => gometry_spherical_construction_probe_windings;
        /// Encoded input-ring validity, excluding consecutive constant fragments.
        ring_validity: u8 => gometry_spherical_construction_ring_validity;
    }

    /// Semantic reference used for winding transport, or +X for no inputs.
    pub fn reference(&self) -> &Ray {
        // SAFETY: the live immutable native owner always retains this initialized
        // reference; the returned borrow cannot outlive the owner.
        unsafe { &*crate::gometry_spherical_construction_reference(self.owner.as_ptr()) }
    }

    fn error(&self) -> &[u8] {
        let mut count = 0;
        // SAFETY: the live owner retains immutable diagnostic storage.
        let data = unsafe {
            crate::gometry_spherical_construction_error(self.owner.as_ptr(), &raw mut count)
        };
        // SAFETY: native string covers these initialized immutable bytes.
        unsafe { borrowed(data.cast(), count) }
    }
}

impl Drop for ConstructionGraph {
    fn drop(&mut self) {
        // SAFETY: this is the sole owner after all buffer borrows end.
        unsafe {
            crate::gometry_spherical_construction_drop(self.owner.as_ptr());
        }
    }
}

/// Borrow one initialized native allocation; normalize its null empty spelling.
unsafe fn borrowed<'a, T>(data: *const T, count: usize) -> &'a [T] {
    if count == 0 {
        &[]
    } else {
        assert!(!data.is_null(), "nonempty native storage has a pointer");
        assert!(
            count
                .checked_mul(size_of::<T>())
                .is_some_and(|bytes| isize::try_from(bytes).is_ok()),
            "native storage fits a Rust slice"
        );
        // SAFETY: caller establishes alignment, initialization, one allocation
        // and its borrowed lifetime; checks establish pointer and byte extent.
        unsafe { std::slice::from_raw_parts(data, count) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_buffers_accept_null_empty_and_live_initialized_storage() {
        // SAFETY: null-plus-zero is the ABI's empty representation.
        assert!(unsafe { borrowed::<Ray>(std::ptr::null(), 0) }.is_empty());
        let storage = [Ray {
            coordinates: [1.0, 0.0, 0.0],
        }];
        // SAFETY: one initialized allocation lives throughout this borrow.
        assert_eq!(unsafe { borrowed(storage.as_ptr(), 1) }[0].coordinates, [
            1.0, 0.0, 0.0
        ]);
    }

    #[test]
    fn callback_initializes_success_and_contains_errors_and_panics() {
        struct CodecPanic;
        fn invoke<F>(
            state: &mut PublicationState<F, u32>,
            direction: &[f64; 3],
            output: *mut Site,
        ) -> c_int
        where
            F: FnMut([f64; 3]) -> Result<Site, u32>,
        {
            // SAFETY: state is exclusive; the caller supplies writable output,
            // and both borrows remain live throughout the synchronous thunk.
            unsafe { publish::<F, u32>((&raw mut *state).cast(), direction.as_ptr(), output) }
        }
        for outcome in 0..3 {
            let mut state = PublicationState {
                publish: |direction| -> Result<Site, u32> {
                    match outcome {
                        0 => Ok(Site {
                            coordinates: [0.0, 0.0],
                            ray: direction,
                        }),
                        1 => Err(17),
                        _ => std::panic::panic_any(CodecPanic),
                    }
                },
                failure: None,
            };
            let direction = [1.0, 0.0, 0.0];
            let mut output = std::mem::MaybeUninit::<Site>::uninit();
            let status = invoke(&mut state, &direction, output.as_mut_ptr());
            match outcome {
                0 => {
                    assert_eq!(status, 0);
                    // SAFETY: successful callback initialized the whole site.
                    assert_eq!(unsafe { output.assume_init() }.ray, direction);
                },
                1 => assert!(matches!(state.failure, Some(CallbackFailure::Error(17)))),
                _ => {
                    assert_ne!(status, 0);
                    let Some(CallbackFailure::Panic(payload)) = state.failure else {
                        panic!("callback retains the original panic");
                    };
                    assert!(payload.is::<CodecPanic>());
                },
            }
        }
    }

    fn site(longitude: f64, latitude: f64) -> Site {
        let (sine_lon, cosine_lon) = longitude.to_radians().sin_cos();
        let (sine_lat, cosine_lat) = latitude.to_radians().sin_cos();
        Site {
            coordinates: [longitude, latitude],
            ray: [cosine_lat * cosine_lon, cosine_lat * sine_lon, sine_lat],
        }
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "passed as a fallible publication callback to ConstructionGraph::build"
    )]
    fn encode([x, y, z]: [f64; 3]) -> Result<Site, u32> {
        Ok(site(
            y.atan2(x).to_degrees(),
            z.atan2(x.hypot(y)).to_degrees(),
        ))
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn canonical_graph_retains_actual_encoded_rays_and_original_endpoint_images() {
        let graph = {
            let arcs = [
                Arc {
                    endpoints: [site(10.0, 13.0), site(12.0, 13.0)],
                },
                Arc {
                    endpoints: [site(11.0, 12.0), site(11.0, 14.0)],
                },
            ];
            // SAFETY: admitted short arcs and codec outputs have finite
            // near-unit rays; no ring ranges. Inputs live through construction.
            unsafe { ConstructionGraph::build(&arcs, &[], &[], encode) }.unwrap()
        };
        assert_eq!(graph.input_endpoints().len(), 2);
        assert!(
            graph
                .offsets()
                .array_windows::<2>()
                .all(|[start, end]| start < end),
            "native occurrences belong to semantic sources, never chart structure"
        );
        for (published, ray) in graph.sites().iter().zip(graph.rays()) {
            assert_eq!(
                published.ray.map(f64::to_bits),
                ray.coordinates.map(f64::to_bits)
            );
            assert_eq!(
                site(published.coordinates[0], published.coordinates[1])
                    .ray
                    .map(f64::to_bits),
                published.ray.map(f64::to_bits)
            );
        }
        let ends = graph.input_endpoints();
        assert!(ends.len() > 1);
        assert_eq!(graph.sites()[ends[0].endpoints[0] as usize].coordinates, [
            10.0, 13.0
        ]);
        assert_eq!(graph.sites()[ends[1].endpoints[1] as usize].coordinates, [
            11.0, 14.0
        ]);
        let mut incident = std::collections::BTreeMap::<u32, u8>::new();
        for (edge, offsets) in graph
            .edges()
            .iter()
            .zip(graph.offsets().array_windows::<2>())
        {
            for &source in &graph.sources()[offsets[0]..offsets[1]] {
                for &node in &edge.endpoints {
                    *incident.entry(node).or_default() |= 1 << source;
                }
            }
        }
        assert!(
            incident.values().any(|&mask| mask == 3),
            "both original fragments share the canonical crossing"
        );
    }

    fn build_with_local_codec(arcs: &[Arc], rings: &[RingRange]) -> (ConstructionGraph, usize) {
        let callbacks = std::rc::Rc::new(std::cell::Cell::new(0_usize));
        let invoking_thread = std::thread::current().id();
        let probes = [
            WindingProbe {
                vertex: Ray {
                    coordinates: site(11.0, 11.0).ray,
                },
                departure: Ray {
                    coordinates: [0.0, 0.0, 1.0],
                },
            },
            WindingProbe {
                vertex: Ray {
                    coordinates: [1.0, 0.0, 0.0],
                },
                departure: Ray {
                    coordinates: [0.0, 1.0, 0.0],
                },
            },
        ];
        // SAFETY: callers supply finite short arcs and closed in-bounds rings.
        // The codec encodes/re-admits approximately unit rays within the native
        // radius. Its non-Send Rc capture lives through this synchronous build.
        let graph = unsafe {
            ConstructionGraph::build(arcs, rings, &probes, |direction| {
                assert_eq!(std::thread::current().id(), invoking_thread);
                callbacks.set(callbacks.get().wrapping_add(1));
                encode(direction)
            })
        }
        .unwrap();
        (graph, callbacks.get())
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn completed_graph_moves_and_drops_after_its_non_send_codec_is_gone() {
        let invoking_thread = std::thread::current().id();
        let arcs = [
            Arc {
                endpoints: [site(10.0, 13.0), site(12.0, 13.0)],
            },
            Arc {
                endpoints: [site(11.0, 12.0), site(11.0, 14.0)],
            },
        ];
        let (graph, callbacks) = build_with_local_codec(&arcs, &[]);
        assert!(
            callbacks > 0,
            "the genuine crossing invokes its non-Send local codec before transfer"
        );
        std::thread::spawn(move || {
            assert_ne!(std::thread::current().id(), invoking_thread);
            let [start, end] = graph.input_endpoints()[0].endpoints;
            assert_eq!(graph.sites()[start as usize].coordinates, [10.0, 13.0]);
            assert_eq!(graph.sites()[end as usize].coordinates, [12.0, 13.0]);
            assert!(graph.sources().iter().all(|&source| source < 2));
            assert!(graph.error().is_empty());
            drop(graph);
        })
        .join()
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn scoped_threads_share_frozen_buffers_after_local_codec_destruction() {
        let points = [site(10.0, 10.0), site(12.0, 10.0), site(11.0, 12.0)];
        let arcs = std::array::from_fn::<_, 3, _>(|index| Arc {
            endpoints: [points[index], points[(index + 1) % 3]],
        });
        let (graph, _) = build_with_local_codec(&arcs, &[RingRange {
            fragments: [0, 3],
            winding: crate::RingWinding::Encoded,
        }]);
        let sites = graph.sites();
        let rays = graph.rays();
        let ready = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let graph = &graph;
                let ready = &ready;
                scope.spawn(move || {
                    ready.wait();
                    assert!(!sites.is_empty());
                    assert_eq!(sites.len(), rays.len());
                    for (site, ray) in sites.iter().zip(rays) {
                        assert_eq!(
                            site.ray.map(f64::to_bits),
                            ray.coordinates.map(f64::to_bits)
                        );
                    }
                    for (edge, expected) in graph.input_endpoints().iter().zip(&arcs) {
                        for (node, site) in edge.endpoints.into_iter().zip(expected.endpoints) {
                            assert_eq!(sites[node as usize].coordinates, site.coordinates);
                        }
                    }
                    assert_eq!(graph.input_endpoints().len(), 3);
                    assert_eq!(graph.offsets().len(), graph.edges().len() + 1);
                    assert_eq!(graph.offsets().last().copied(), Some(graph.sources().len()));
                    assert!(graph.sources().iter().all(|&source| source < 3));
                    assert_eq!(graph.reference_windings().len(), 1);
                    assert_eq!(graph.probe_windings(), [1, 0]);
                    assert_eq!(graph.ring_validity(), [1]);
                    assert!(
                        graph
                            .reference()
                            .coordinates
                            .into_iter()
                            .all(f64::is_finite)
                    );
                    assert!(graph.error().is_empty());
                });
            }
            ready.wait();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn seeded_antipodal_reference_and_readonly_germs_do_not_publish_source_sites() {
        let points = [site(0.0, 0.0), site(10.0, 0.0), site(0.0, 10.0)];
        let arcs = std::array::from_fn::<_, 3, _>(|index| Arc {
            endpoints: [points[index], points[(index + 1) % 3]],
        });
        let rings = [RingRange {
            fragments: [0, 3],
            winding: crate::RingWinding::Seeded {
                reference: [-1.0, 0.0, 0.0],
                value: 0,
            },
        }];
        let probes = [
            WindingProbe {
                vertex: Ray {
                    coordinates: site(2.0, 2.0).ray,
                },
                departure: Ray {
                    coordinates: [0.0, 0.0, 1.0],
                },
            },
            WindingProbe {
                vertex: Ray {
                    coordinates: [-1.0, 0.0, 0.0],
                },
                departure: Ray {
                    coordinates: [0.0, 1.0, 0.0],
                },
            },
        ];
        // SAFETY: actual finite minor arcs close; the normalized seed is outside
        // the small left triangle and both read-only germs are admitted rays.
        let graph = unsafe {
            ConstructionGraph::build::<_, ()>(&arcs, &rings, &probes, |_| {
                panic!("read-only probes must not request publication")
            })
        }
        .unwrap();
        assert_eq!(graph.probe_windings(), [1, 0]);
        assert_eq!(graph.ring_validity(), [1]);
        assert!(graph.sites().iter().all(|site| {
            points.iter().any(|input| {
                input.coordinates.map(f64::to_bits) == site.coordinates.map(f64::to_bits)
            })
        }));
        for (input, ends) in arcs.iter().zip(graph.input_endpoints()) {
            assert_eq!(
                ends.endpoints
                    .map(|node| graph.sites()[node as usize].coordinates),
                input.endpoints.map(|site| site.coordinates)
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn canonical_construction_returns_codec_errors_and_resumes_panics_after_cleanup() {
        struct CodecPanic;
        let arcs = [
            Arc {
                endpoints: [site(10.0, 13.0), site(12.0, 13.0)],
            },
            Arc {
                endpoints: [site(11.0, 12.0), site(11.0, 14.0)],
            },
        ];
        // SAFETY: real finite admitted arcs cross and request a generated site.
        let error = unsafe { ConstructionGraph::build(&arcs, &[], &[], |_| Err(17_u32)) };
        assert!(matches!(error, Err(PublicationError::Codec(17))));
        let panic = catch_unwind(|| {
            // SAFETY: admitted crossing arcs request the synchronous callback.
            unsafe {
                ConstructionGraph::build::<_, u32>(&arcs, &[], &[], |_| {
                    std::panic::panic_any(CodecPanic)
                })
            }
        });
        assert!(panic.unwrap_err().is::<CodecPanic>());
    }
}
