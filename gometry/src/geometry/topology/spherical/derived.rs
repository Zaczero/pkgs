//! Derived spherical relationships with caller-owned original interval labels.
//!
//! Proxies enter the existing encoded native builder and cube/world cell
//! importer. Their fragment ordinals address separate caller bindings; no
//! SourceCatalog or original SourceSection is fabricated from mapped coordinates.

use std::ops::Range;

use gometry_spherical_sys::{self as native, RingRange};

use super::atoms::{AtomGeometry, NativeAtoms};
use super::cells::import_native_cells;
use super::graph::{construct_encoded, occurrence_source_row, occurrence_source_rows};
use super::publication;
use super::world::WorldCells;
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::embedding_completion::mapped::{MappedAttempt, MappedSampleRequest};
use crate::geometry::graph::CellTopology;
use crate::geometry::{GeometryErrorKind, Point, same_topological_coordinate};

/// A jointly constructed spherical drawing without original record ownership.
///
/// Bindings may borrow immutable original groups. Construction only observes
/// their mapped proxy endpoints; field/location resolution stays with those
/// original groups. Transparent computational cuts do not acquire bindings.
pub(in crate::geometry) struct DerivedSphericalDrawing<B> {
    native: native::ConstructionGraph,
    atoms: NativeAtoms,
    /// Semantic faces behind the ideal cube-corner winding probes.
    seed_faces: Vec<u32>,
    world: WorldCells,
    bindings: Vec<B>,
    site_uses: CsrRows<DerivedSphericalSiteUse>,
}

/// One named proxy's eligible contribution at a final encoded site.
pub(in crate::geometry) struct DerivedSphericalSiteUse {
    /// Ordinal in the drawing's separate original-interval binding column.
    pub(in crate::geometry) input: u32,
    /// Actual input-proxy endpoint images, not an inverse parameter estimate.
    /// The original binding decides whether either endpoint is a stored record.
    pub(in crate::geometry) endpoints: [bool; 2],
}

/// Exact equality of published finite ray lanes, including equivalent signed zeros.
/// Neither angular proximity nor scale equivalence establishes encoded closure.
fn same_encoded_ray(a: [f64; 3], b: [f64; 3]) -> bool {
    a.into_iter()
        .zip(b)
        .all(|(left, right)| same_topological_coordinate(left, right))
}

impl<B> DerivedSphericalDrawing<B> {
    /// Node finite, source-bound minor-arc proxies through the ordinary codec.
    ///
    /// Rings are disjoint ranges in input order and must close after encoding.
    /// An undefined encoded antipodal chord requests original-source refinement.
    /// A valid long minor arc does not invent a midpoint of a mapped chord.
    /// Rejected attempts discard their bindings;
    /// the caller retains the unchanged original sources and pending work.
    pub(in crate::geometry) fn build(
        frame: GeographicFrame,
        inputs: Vec<([Point; 2], B)>,
        rings: &[Range<usize>],
    ) -> Result<MappedAttempt<Self>> {
        let mut arcs = Vec::with_capacity(inputs.len());
        let mut bindings = Vec::with_capacity(inputs.len());
        let mut refinement = Vec::new();
        for (edge, (points, binding)) in inputs.into_iter().enumerate() {
            let endpoints = [
                publication::site(frame, points[0])?,
                publication::site(frame, points[1])?,
            ];
            let [a, b] = endpoints.map(|site| site.ray);
            if super::graph::encoded_antipodal(a, b)? {
                refinement.push(MappedSampleRequest::Curve {
                    edge,
                    near: points[0],
                });
            }
            arcs.push(native::Arc { endpoints });
            bindings.push(binding);
        }
        if !refinement.is_empty() {
            return Ok(MappedAttempt::Refine(refinement));
        }
        let mut previous = 0;
        let mut ranges = Vec::with_capacity(rings.len());
        for ring in rings {
            let sequence = arcs
                .get(ring.clone())
                .filter(|sequence| ring.start >= previous && !sequence.is_empty())
                .ok_or_else(|| {
                    GeometryErrorKind::message(
                        "derived spherical rings must be disjoint nonempty input ranges",
                    )
                })?;
            if sequence
                .iter()
                .zip(sequence.iter().cycle().skip(1))
                .any(|(left, right)| {
                    !same_encoded_ray(left.endpoints[1].ray, right.endpoints[0].ray)
                })
            {
                return Err(GeometryErrorKind::message(
                    "derived spherical ring proxies do not form a closed encoded walk",
                ));
            }
            ranges.push(RingRange {
                fragments: [ring.start, ring.end],
                winding: native::RingWinding::Encoded,
            });
            previous = ring.end;
        }
        // SAFETY: the model codec admitted finite approximately unit rays;
        // undefined antipodal pairs returned source-refinement feedback above.
        // Range bounds, disjointness and encoded closure were checked here.
        let native = unsafe { construct_encoded(frame, &arcs, &ranges) }?;
        let (atoms, computation, charts, world) = import_native_cells(&native)?;
        let seed_faces = charts
            .iter()
            .zip(&world.chart_faces)
            .map(|(chart, faces)| chart.seed_face.in_world(faces))
            .collect();
        drop((computation, charts));
        let mut inputs_at_site = vec![Vec::<u32>::new(); native.sites().len()];
        for (edge, inputs) in native.edges().iter().zip(occurrence_source_rows(&native)) {
            for node in edge.endpoints {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "native edge endpoints name sites in the aligned source-use census"
                )]
                let site = &mut inputs_at_site[node as usize];
                site.extend_from_slice(inputs);
            }
        }
        let count = inputs_at_site.iter_mut().fold(0_usize, |count, inputs| {
            inputs.sort_unstable();
            inputs.dedup();
            count.wrapping_add(inputs.len())
        });
        let mut site_uses = CsrBuilder::<_, usize>::with_capacity(count, native.sites().len());
        for (node, inputs) in inputs_at_site.into_iter().enumerate() {
            site_uses.push_row(inputs.into_iter().map(|input| {
                #[expect(clippy::indexing_slicing, reason = "native occurrence sources name original proxies in the input-endpoint census")]
                let endpoints = native.input_endpoints()[input as usize].endpoints;
                let endpoints = endpoints.map(|endpoint| endpoint as usize == node);
                DerivedSphericalSiteUse { input, endpoints }
            }))?;
        }
        Ok(MappedAttempt::Admitted(Self {
            native,
            atoms,
            seed_faces,
            world,
            bindings,
            site_uses: site_uses.finish_rows()?,
        }))
    }

    /// Original interval label, distinct from an original native fragment.
    #[expect(
        clippy::indexing_slicing,
        reason = "issued proxy uses name the associated binding captured at input admission"
    )]
    pub(in crate::geometry) fn binding(&self, input: u32) -> &B {
        &self.bindings[input as usize]
    }

    /// Canonical emitted angular coordinates of an actual native site.
    #[expect(
        clippy::indexing_slicing,
        reason = "issued node IDs name sites of this same native construction"
    )]
    pub(in crate::geometry) fn point(&self, node: u32) -> Point {
        let [x, y] = self.native.sites()[node as usize].coordinates;
        Point::new_raw_xy(x, y)
    }

    /// Actual encoded normal direction used by contacts and native face hosts.
    #[expect(
        clippy::indexing_slicing,
        reason = "issued node IDs name rays of this same native construction"
    )]
    pub(in crate::geometry) fn ray(&self, node: u32) -> [f64; 3] {
        self.native.rays()[node as usize].coordinates
    }

    /// Every contributing proxy once, including collapsed point fragments.
    pub(in crate::geometry) fn site_uses(&self, node: u32) -> &[DerivedSphericalSiteUse] {
        self.site_uses.row(node as usize)
    }

    /// Input interval ordinals and traversal orientations on a world span.
    ///
    /// Duplicate occurrences remain geometric uses; source field evaluation
    /// coalesces eligible original edges per recipient/final site later.
    pub(in crate::geometry) fn span_uses(
        &self,
        span: usize,
    ) -> impl Iterator<Item = (u32, bool)> + '_ {
        let atom = self.world.span_atom(&self.atoms, span);
        let AtomGeometry::Span([start_node, _]) = atom.geometry else {
            unreachable!("world spans exclude point atoms")
        };
        self.atoms
            .occurrences(atom)
            .iter()
            .flat_map(move |&occurrence| {
                #[expect(clippy::indexing_slicing, reason = "a native atom's occurrences index this construction's actual input edge images")]
                let [source_start, _] = self.native.edges()[occurrence as usize].endpoints;
                let reversed = source_start != start_node;
                occurrence_source_row(&self.native, occurrence)
                    .iter()
                    .copied()
                    .map(move |input| (input, reversed))
            })
    }

    /// Structural validity of each supplied encoded input ring, in input order.
    ///
    /// Consecutive constant fragments are excluded by the native owner. A false
    /// result is not evidence of an Empty or Full selected image: callers must
    /// resolve invalid or collapsed proxies before using their winding seeds.
    /// This describes input proxies, not a later selected publication.
    pub(in crate::geometry) fn ring_validity(&self) -> impl ExactSizeIterator<Item = bool> + '_ {
        self.native.ring_validity().iter().map(|&valid| valid != 0)
    }

    /// Ring windings at each native cube seed, in the supplied ring order.
    pub(in crate::geometry) fn face_windings(&self) -> &[i64] {
        self.native.probe_windings()
    }

    /// Cube chart seed faces in this drawing's global face namespace.
    pub(in crate::geometry) fn seed_faces(&self) -> impl Iterator<Item = u32> + '_ {
        self.seed_faces.iter().copied()
    }
}

impl<B> CellTopology for DerivedSphericalDrawing<B> {
    fn node_count(&self) -> usize {
        self.native.sites().len()
    }

    fn span_count(&self) -> usize {
        self.world.span_atoms().len()
    }

    fn face_count(&self) -> usize {
        self.world.face_count()
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        let AtomGeometry::Span(nodes) = self.world.span_atom(&self.atoms, span).geometry else {
            unreachable!("world spans have two endpoints")
        };
        nodes
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).face
    }

    fn successor(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).next
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.world.incident_darts(node).iter().copied()
    }

    /// The semantic world yields isolated hosts in increasing node order.
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.world
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edge(a: [f64; 2], b: [f64; 2]) -> [Point; 2] {
        [Point::new_raw_xy(a[0], a[1]), Point::new_raw_xy(b[0], b[1])]
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical construction")]
    fn derived_crossing_keeps_separate_interval_labels_and_no_endpoint_preference() {
        let label = String::from("retained interval");
        let attempt = DerivedSphericalDrawing::build(
            GeographicFrame::crs84(),
            vec![
                (edge([-10.0, 0.0], [10.0, 0.0]), label.as_str()),
                (edge([0.0, -10.0], [0.0, 10.0]), label.as_str()),
                (edge([5.0, 0.0], [-5.0, 0.0]), label.as_str()),
            ],
            &[],
        )
        .unwrap();
        let MappedAttempt::Admitted(drawing) = attempt else {
            panic!("ordinary short arcs must be constructed together")
        };
        let node = (0..drawing.node_count())
            .find(|&node| same_encoded_ray(drawing.ray(node as u32), [1.0, 0.0, 0.0]))
            .unwrap() as u32;
        let uses = drawing.site_uses(node);
        assert_eq!(uses.iter().map(|use_| use_.input).collect::<Vec<_>>(), [
            0, 1, 2
        ]);
        assert!(uses.iter().all(|use_| use_.endpoints == [false, false]));
        assert_eq!(*drawing.binding(uses[0].input), label.as_str());
    }

    #[test]
    fn antipodal_proxy_requests_actual_source_refinement_before_native_construction() {
        let attempt = DerivedSphericalDrawing::build(
            GeographicFrame::crs84(),
            vec![(edge([0.0, 0.0], [180.0, 0.0]), ())],
            &[],
        )
        .unwrap();
        let MappedAttempt::Refine(requests) = attempt else {
            panic!("an undefined antipodal proxy needs an original-source sample")
        };
        assert_eq!(requests.len(), 1);
        assert!(matches!(requests[0], MappedSampleRequest::Curve {
            edge: 0,
            ..
        }));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical construction")]
    fn defined_long_proxy_keeps_its_original_interval_without_refinement() {
        let MappedAttempt::Admitted(drawing) = DerivedSphericalDrawing::build(
            GeographicFrame::crs84(),
            vec![(edge([0.0, 0.0], [179.0, 0.0]), "whole")],
            &[],
        )
        .unwrap() else {
            panic!("a defined minor arc does not need a proxy midpoint");
        };
        assert_eq!(drawing.node_count(), 2);
        assert_eq!(drawing.span_count(), 1);
        let uses = drawing.span_uses(0).collect::<Vec<_>>();
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].0, 0);
        assert_eq!(*drawing.binding(0), "whole");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical construction")]
    fn constant_native_proxy_keeps_original_interval_at_its_endpoint_image() {
        let MappedAttempt::Admitted(drawing) = DerivedSphericalDrawing::build(
            GeographicFrame::crs84(),
            vec![(edge([0.0, 0.0], [0.0, 0.0]), "constant")],
            &[],
        )
        .unwrap() else {
            panic!("a constant admitted proxy needs no source subdivision");
        };
        let node = (0..drawing.node_count())
            .find(|&node| same_encoded_ray(drawing.ray(node as u32), [1.0, 0.0, 0.0]))
            .unwrap() as u32;
        let uses = drawing.site_uses(node);
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].input, 0);
        assert_eq!(uses[0].endpoints, [true, true]);
        assert_eq!(*drawing.binding(uses[0].input), "constant");
        assert!((0..drawing.span_count()).all(|span| drawing.span_uses(span).count() == 0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical construction")]
    fn derived_world_scaffold_has_no_invented_source_contributors() {
        use crate::geometry::graph::support::{BoundarySeed, BoundarySupportAttempt, RowSupport};

        let MappedAttempt::Admitted(drawing) =
            DerivedSphericalDrawing::<()>::build(GeographicFrame::crs84(), Vec::new(), &[])
                .unwrap()
        else {
            panic!("the empty proxy inventory needs no positional refinement")
        };
        assert_eq!(drawing.face_count(), 1);
        assert_eq!(drawing.node_count(), 0);
        assert_eq!(drawing.span_count(), 0);
        let seeds = drawing.seed_faces().collect::<Vec<_>>();
        assert!(!seeds.is_empty());
        assert!(seeds.iter().all(|&face| face == 0));
        assert!(drawing.face_windings().is_empty());
        for node in 0..drawing.node_count() {
            assert!(drawing.site_uses(node as u32).is_empty());
        }
        for span in 0..drawing.span_count() {
            assert_eq!(drawing.span_uses(span).count(), 0);
        }
        let BoundarySupportAttempt::Admitted(support) =
            RowSupport::from_boundaries(&drawing, 2, |_, _| {}, &[BoundarySeed {
                face: 0,
                rows: vec![0, 1],
            }])
            .unwrap()
        else {
            panic!("Full rows must compose over native background without invented boundaries")
        };
        assert!(
            support
                .faces
                .iter()
                .all(|&face| support.sets.count(face) == 2)
        );
    }
}
