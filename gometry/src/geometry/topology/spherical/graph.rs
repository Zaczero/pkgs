//! Canonical encoded construction before membership and selection.

pub(super) mod original;

use gometry_spherical_sys::{self as native, RingRange};
pub(super) use original::events::OriginalEvents;

use super::publication;
use crate::error::{ResourceError, Result};
use crate::geographic::NormalArc;
use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
use crate::geometry::GeometryErrorKind;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};

/// Native canonical graph with actual encoded rays and original-fragment IDs.
///
/// No native buffer is independently owned or mutable. Borrowed slices end
/// before the one native owner is dropped. Construction contains codec failures
/// and panics at the callback boundary. The completed native result is frozen
/// and shareable; construction and its codec execute on the invoking thread.
/// Selection and publication consume these same encoded sites.
pub(in crate::geometry) struct SphericalGraph {
    /// Owned native construction; buffers borrow this field.
    pub(super) native: native::ConstructionGraph,
    fragments: Vec<SourceFragment>,
    /// Original directed cancellation, independent of native validity and snapping.
    pub(super) ring_retraces: Vec<bool>,
}

/// Source-use rows published in directed native occurrence order.
/// The native graph owns both the boundaries and the referenced input IDs.
#[expect(
    clippy::indexing_slicing,
    reason = "the native graph issues monotonic ends for its own source bank"
)]
pub(super) fn occurrence_source_rows(
    graph: &native::ConstructionGraph,
) -> impl ExactSizeIterator<Item = &[u32]> + '_ {
    let sources = graph.sources();
    graph
        .offsets()
        .array_windows::<2>()
        .map(move |&[start, end]| &sources[start..end])
}

/// Original input IDs contributing to an admitted directed occurrence.
pub(super) fn occurrence_source_row(graph: &native::ConstructionGraph, occurrence: u32) -> &[u32] {
    occurrence_source_rows(graph)
        .nth(occurrence as usize)
        .expect("admitted native occurrence")
}

/// Original record represented by one native input fragment.
///
/// Edge intervals precede angular publication and snapping. Later event
/// evaluation uses that original source, never the fragment's published XY.
#[derive(Clone, Copy, Debug)]
pub(in crate::geometry) enum SourceFragment {
    /// A whole original carrier or a source-conditioned interval. A conditioning
    /// waypoint is not an independently authored original record.
    Edge {
        /// Original edge ordinal in the inventory's path traversal.
        source: usize,
        /// Original angular interval retained through source conditioning.
        section: SourceSection,
    },
    /// An explicit original point, inserted as a degenerate native edge.
    Point {
        /// Index in the inventory's original point records.
        source: usize,
    },
}

/// The intervals source conditioning can produce on an original angular arc.
#[derive(Clone, Copy, Debug)]
pub(in crate::geometry) enum SourceSection {
    /// The original arc from parameter zero through one.
    Whole,
    /// Parameters zero through one half; only the start is an original vertex.
    FirstHalf,
    /// Parameters one half through one; only the end is an original vertex.
    SecondHalf,
}

impl SourceSection {
    /// Closed original angular-parameter eligibility interval.
    pub(in crate::geometry) const fn interval(self) -> [f64; 2] {
        match self {
            Self::Whole => [0.0, 1.0],
            Self::FirstHalf => [0.0, 0.5],
            Self::SecondHalf => [0.5, 1.0],
        }
    }
}

impl SphericalGraph {
    /// Node admitted original source arcs in inventory order.
    ///
    /// Returned IDs retain the original carrier and angular interval. A long
    /// minor arc stays whole when its actual encoding and original endpoints
    /// share an open hemisphere. Only an unusable first encoding needs its true
    /// source midpoint; that waypoint supplies no additional original field ID.
    pub(super) fn build(sources: &SourceCatalog) -> Result<Self> {
        let frame = sources.spherical_frame();
        let PreparedInputs {
            arcs,
            fragments: source_fragments,
        } = prepare_inputs(sources)?;
        let ring_count = sources
            .paths
            .iter()
            .filter(|path| matches!(path.kind, SourcePathKind::Ring { .. }))
            .count();
        let mut ring_retraces = Vec::with_capacity(ring_count);
        let mut ring_ranges = Vec::with_capacity(ring_count);
        for path in sources
            .paths
            .iter()
            .filter(|path| matches!(path.kind, SourcePathKind::Ring { .. }))
        {
            let fragments = [path.edges.start, path.edges.end].map(|bound| {
                source_fragments.partition_point(|fragment| {
                    matches!(fragment, SourceFragment::Edge { source, .. } if *source < bound)
                })
            });
            let [first, last] = fragments;
            #[expect(
                clippy::indexing_slicing,
                reason = "both source partitions were found in the aligned fragment and arc census"
            )]
            let (ring_arcs, ring_fragments) = (&arcs[first..last], &source_fragments[first..last]);
            let original = original::encoding(frame, path, ring_arcs, ring_fragments)?;
            ring_retraces.push(original.retraces);
            ring_ranges.push(RingRange {
                fragments,
                winding: original.winding,
            });
        }
        // SAFETY: initialized admitted rays form non-antipodal input pairs.
        // Ring ranges are disjoint closed paths with at least three fragments;
        // source conditioning only subdivides those original edges.
        let graph = unsafe { construct_encoded(frame, &arcs, &ring_ranges) }?;
        Ok(Self {
            native: graph,
            fragments: source_fragments,
            ring_retraces,
        })
    }

    /// Original-source mappings for the native fragment IDs in provenance.
    pub(in crate::geometry) fn input_fragments(&self) -> &[SourceFragment] {
        &self.fragments
    }

    /// Original role of an input fragment named by this native construction.
    #[expect(
        clippy::indexing_slicing,
        reason = "native occurrence rows issue fragment IDs in this aligned source census"
    )]
    pub(super) fn input_fragment(&self, fragment: u32) -> SourceFragment {
        self.fragments[fragment as usize]
    }

    /// Lend every source fragment of one directed construction occurrence.
    ///
    /// Coincident contributors remain separate; callers decide their own
    /// row/field eligibility. The occurrence belongs to this graph's atom table.
    pub(super) fn occurrence_fragments(
        &self,
        occurrence: u32,
    ) -> impl Iterator<Item = SourceFragment> + '_ {
        self.occurrence_fragment_ids(occurrence)
            .iter()
            .map(|&fragment| self.input_fragment(fragment))
    }

    /// Input identities contributing to this directed occurrence.
    pub(super) fn occurrence_fragment_ids(&self, occurrence: u32) -> &[u32] {
        occurrence_source_row(&self.native, occurrence)
    }

    /// Directed endpoints in the same node namespace as this occurrence.
    #[expect(
        clippy::indexing_slicing,
        reason = "the native graph issues occurrence IDs in its directed edge census"
    )]
    pub(super) fn occurrence_ends(&self, occurrence: u32) -> [u32; 2] {
        self.native.edges()[occurrence as usize].endpoints
    }

    /// First and last visits of this actual input fragment.
    #[expect(
        clippy::indexing_slicing,
        reason = "input fragments and their native endpoint slots have the same issuing order"
    )]
    pub(super) fn input_ends(&self, fragment: u32) -> [u32; 2] {
        self.native.input_endpoints()[fragment as usize].endpoints
    }

    /// Pair each actual input's role with its directed endpoint visits.
    pub(super) fn inputs(&self) -> impl ExactSizeIterator<Item = (SourceFragment, [u32; 2])> + '_ {
        self.fragments.iter().copied().zip(
            self.native
                .input_endpoints()
                .iter()
                .map(|input| input.endpoints),
        )
    }

    /// Actual canonical image of an admitted original point root.
    ///
    /// Point fragments follow all edge fragments in source order. Consumers
    /// borrow this lookup rather than reconstructing the storage convention.
    pub(super) fn original_point_endpoint(&self, source: usize) -> Option<u32> {
        let first = self
            .fragments
            .partition_point(|fragment| matches!(fragment, SourceFragment::Edge { .. }));
        let index = first.checked_add(source)?;
        let SourceFragment::Point { source: found } = self.fragments.get(index)? else {
            return None;
        };
        if *found != source {
            return None;
        }
        Some(self.native.input_endpoints().get(index)?.endpoints[0])
    }

    /// Actual images of an original edge's endpoints, excluding split midpoints.
    ///
    /// Original edges occupy ordered, contiguous fragment groups before explicit
    /// points. Unknown original edge ordinals return `None`.
    pub(super) fn original_edge_endpoints(&self, source: usize) -> Option<[u32; 2]> {
        let start = self.fragments.partition_point(
            |fragment| matches!(fragment, SourceFragment::Edge { source: id, .. } if *id < source),
        );
        let end = self.fragments.partition_point(
            |fragment| matches!(fragment, SourceFragment::Edge { source: id, .. } if *id <= source),
        );
        let SourceFragment::Edge { source: found, .. } = self.fragments.get(start)? else {
            return None;
        };
        if *found != source {
            return None;
        }
        let endpoints = self.native.input_endpoints();
        Some([
            endpoints.get(start)?.endpoints[0],
            endpoints.get(end.checked_sub(1)?)?.endpoints[1],
        ])
    }
}

/// The actual first input fragments, shared by native construction and original
/// event settlement. Conditioning policy and fragment clocks have one owner.
struct PreparedInputs {
    arcs: Vec<native::Arc>,
    fragments: Vec<SourceFragment>,
}

fn prepare_inputs(sources: &SourceCatalog) -> Result<PreparedInputs> {
    let frame = sources.spherical_frame();
    let original_count = sources
        .edge_count()
        .checked_add(sources.points.len())
        .ok_or(ResourceError::SizeOverflow)?;
    let mut arcs = Vec::with_capacity(original_count);
    let mut fragments = Vec::with_capacity(original_count);
    let mut conditioning = None;
    for (source, records) in sources.edges().enumerate() {
        let [start, end] = records;
        let endpoints = [
            publication::site(frame, start)?,
            publication::site(frame, end)?,
        ];
        let [ax, ay, az] = endpoints[0].ray;
        let [bx, by, bz] = endpoints[1].ray;
        let needs_conditioning = if ax * bx + ay * by + az * bz < -0.5 {
            if conditioning.is_none() {
                conditioning = Some(Predicates::new()?);
            }
            requires_source_conditioning(
                frame,
                records,
                [endpoints[0].ray, endpoints[1].ray],
                conditioning
                    .as_ref()
                    .expect("prepared long-source predicates"),
            )?
        } else {
            false
        };
        if needs_conditioning {
            let arc = NormalArc::from_admitted(frame, &records)?
                .expect("opposing endpoint rays describe a nonconstant arc");
            let (direction, _) = arc.differential(0.0);
            let midpoint = publication::generated(frame, direction)?;
            for (endpoints, section) in [
                ([endpoints[0], midpoint], SourceSection::FirstHalf),
                ([midpoint, endpoints[1]], SourceSection::SecondHalf),
            ] {
                arcs.push(native::Arc { endpoints });
                fragments.push(SourceFragment::Edge { source, section });
            }
        } else {
            arcs.push(native::Arc { endpoints });
            fragments.push(SourceFragment::Edge {
                source,
                section: SourceSection::Whole,
            });
        }
    }
    for (source, record) in sources.points.iter().enumerate() {
        let direction = publication::site(frame, record.point)?;
        arcs.push(native::Arc {
            endpoints: [direction; 2],
        });
        fragments.push(SourceFragment::Point { source });
    }
    i32::try_from(arcs.len()).map_err(|_| ResourceError::SizeOverflow)?;
    Ok(PreparedInputs { arcs, fragments })
}

/// Exact encoded antipodality, independent of unequal near-unit ray lengths.
pub(super) fn encoded_antipodal(a: [f64; 3], b: [f64; 3]) -> Result<bool> {
    use crate::geometry::ExactDyadic;

    if a.iter().zip(b).map(|(a, b)| a * b).sum::<f64>() >= 0.0 {
        return Ok(false);
    }
    let [a, b] = [a, b].map(|ray| ray.map(ExactDyadic::from_f64));
    let [ax, ay, az] = &a;
    let [bx, by, bz] = &b;
    for ([a, b], [c, d]) in [
        ([ax, ay], [bx, by]),
        ([ay, az], [by, bz]),
        ([az, ax], [bz, bx]),
    ] {
        if !a.try_product(d)?.try_subtract(b.try_product(c)?)?.is_zero() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Qualify the long first-encoding carrier rather than imposing a length limit.
fn requires_source_conditioning(
    frame: crate::geographic::GeographicFrame,
    records: [crate::geometry::Point; 2],
    endpoints: [[f64; 3]; 2],
    predicates: &Predicates,
) -> Result<bool> {
    if encoded_antipodal(endpoints[0], endpoints[1])? {
        return Ok(true);
    }
    let [[ax, ay, az], [bx, by, bz]] = endpoints;
    let center = Direction::Native([ax + bx, ay + by, az + bz]);
    let originals = records
        .map(|point| predicates.original(frame, point))
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    for original in &originals {
        if predicates.dot(center, Direction::Original(original))? != ExactSign::Positive {
            return Ok(true);
        }
    }
    for endpoint in endpoints {
        if predicates.dot(center, Direction::Native(endpoint))? != ExactSign::Positive {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Run the one native noder with this model's canonical generated-site codec.
///
/// # Safety
/// Every input is an admitted finite approximately unit encoded site; endpoint
/// pairs are non-antipodal. Ring ranges are disjoint, in bounds and describe
/// closed directed paths. Seeded references are off their encoded input and
/// carry its normalized integer winding. Original and derived binding meanings stay outside
/// this geometric boundary.
pub(super) unsafe fn construct_encoded(
    frame: crate::geographic::GeographicFrame,
    arcs: &[native::Arc],
    rings: &[RingRange],
) -> Result<native::ConstructionGraph> {
    // SAFETY: the caller admits the input arcs and closed ranges. The existing
    // codec re-encodes every generated direction within the native construction
    // radius; neither callback state nor builder survives this synchronous call.
    unsafe {
        native::ConstructionGraph::build(
            arcs,
            rings,
            &super::decomposition::winding_probes(),
            |ray| publication::generated(frame, ray),
        )
    }
    .map_err(|error| match error {
        native::PublicationError::Codec(error) => error,
        native::PublicationError::Native(bytes) => GeometryErrorKind::native_message(bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordinateAxes, LineSeq, Point, Shape};

    /// Borrow directed occurrences belonging to one native input fragment.
    fn fragment_edges(
        graph: &SphericalGraph,
        fragment: u32,
    ) -> impl Iterator<Item = [u32; 2]> + '_ {
        graph
            .native
            .edges()
            .iter()
            .zip(occurrence_source_rows(&graph.native))
            .filter_map(move |(edge, inputs)| inputs.contains(&fragment).then_some(edge.endpoints))
    }

    #[rstest::rstest]
    #[case::alone(None, &[], &[])]
    #[case::with_proper_crossing(
        Some("MULTILINESTRING((-100 0,-80 0),(-90 -10,-90 10))"),
        &[2, 2],
        &[[-90.0, 0.0]],
    )]
    #[case::with_point_on_edge(
        Some("GEOMETRYCOLLECTION(LINESTRING(-100 0,-80 0),POINT(-90 0))"),
        &[2, 1],
        &[[-90.0, 0.0]],
    )]
    #[case::with_shared_span(
        Some("MULTILINESTRING((-100 0,-80 0),(-95 0,-85 0))"),
        &[3, 1],
        &[[-95.0, 0.0], [-85.0, 0.0]],
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn a_near_source_join_cannot_route_a_nonincident_original_edge(
        #[case] additional: Option<&str>,
        #[case] additional_counts: &[usize],
        #[case] shared_sites: &[[f64; 2]],
    ) {
        use super::super::cells::OriginalCells;
        use super::super::decomposition::original::SpanNominations;
        use crate::geometry::graph::CellTopology as _;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{Loc, Polygon};

        // This is the actual published mesh triangle, not its pre-encoding
        // source. Its first two retained vertices are distinct, and its third
        // edge does not meet the second vertex.
        let Shape::Polygon(triangle) =
            crate::io::parse_wkt("POLYGON((45 9.999999999999998,45 10,0 11,45 9.999999999999998))")
                .unwrap()
        else {
            panic!("triangle fixture");
        };
        let mut shapes = vec![Shape::Polygon(Polygon::surface(
            SurfaceRing::new(triangle.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ))];
        if let Some(additional) = additional {
            shapes.push(crate::io::parse_wkt(additional).unwrap());
        }
        let frame = GeographicFrame::crs84();
        assert!(
            super::super::spherical_validity(&shapes[0], frame)
                .unwrap()
                .is_none()
        );
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(frame),
            shapes.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let cells = OriginalCells::build(sources).unwrap();
        let support = cells.support_cells();
        let rows = support.original_composition(false).unwrap().rows;
        let events = cells.atlas.events();
        let fragment_edges = |fragment| {
            events
                .occurrences()
                .iter()
                .filter(move |occurrence| occurrence.fragment == fragment)
                .map(|occurrence| occurrence.endpoints)
        };

        // Disconnected genuine contacts must still be noded. Their presence
        // must not enable a different incidence policy for the triangle.
        for (index, &expected) in additional_counts.iter().enumerate() {
            let fragment = u32::try_from(index.wrapping_add(3)).unwrap();
            assert_eq!(
                fragment_edges(fragment).count(),
                expected,
                "actual contact subdivision of fragment {fragment}"
            );
        }
        for expected in shared_sites {
            let [x, y] = *expected;
            let predicates = events.predicates();
            let authored = predicates.original(frame, Point::new_raw_xy(x, y)).unwrap();
            let node = fragment_edges(3)
                .flatten()
                .find(|&node| {
                    predicates
                        .same_direction(events.direction(node), Direction::Original(&authored))
                        .unwrap()
                })
                .expect("the first original contributor retains the exact contact");
            for fragment in [3, 4] {
                assert!(
                    fragment_edges(fragment).any(|edge| edge.contains(&node)),
                    "both actual contributors retain contact {expected:?}"
                );
            }
        }

        let mut stations = SpanNominations::default();
        let selected = rows.boundary_spans(0);
        assert_eq!(selected.len(), 3);
        for (fragment, records) in cells.sources.edges().take(3).enumerate() {
            let ends = events.original_edge_endpoints(fragment);
            assert_ne!(ends[0], ends[1]);
            for (node, record) in ends.into_iter().zip(records) {
                let predicates = events.predicates();
                let authored = predicates.original(frame, record).unwrap();
                assert!(
                    predicates
                        .same_direction(events.direction(node), Direction::Original(&authored))
                        .unwrap()
                );
                assert_eq!(
                    cells
                        .locate_row_point(&rows, 0, record, &mut stations)
                        .unwrap(),
                    Loc::Boundary
                );
            }
            assert!(
                selected.iter().any(|&span| {
                    let actual = support.span_nodes(span);
                    actual == ends || actual == [ends[1], ends[0]]
                }),
                "source fragment {fragment} must survive as an unsplit selected boundary span"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn represented_radian_half_turn_uses_its_original_carrier_and_actual_native_rays() {
        let unit = crate::geographic::AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let endpoints = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(std::f64::consts::PI, 0.0),
        ];
        let shape = Shape::LineString(LineSeq::segment(endpoints[0], endpoints[1]).unwrap());
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(frame),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let graph = SphericalGraph::build(&sources).unwrap();
        assert!(matches!(graph.input_fragments(), [
            SourceFragment::Edge {
                source: 0,
                section: SourceSection::FirstHalf
            },
            SourceFragment::Edge {
                source: 0,
                section: SourceSection::SecondHalf
            },
        ]));
        for (node, expected) in graph
            .original_edge_endpoints(0)
            .unwrap()
            .into_iter()
            .zip(endpoints)
        {
            let actual = &graph.native.sites()[node as usize];
            assert_eq!(actual.coordinates, [expected.x, expected.y]);
            let ray = frame.spherical_direction(expected).unwrap();
            assert_eq!(actual.ray, ray);
        }
        assert!(
            graph
                .native
                .sites()
                .iter()
                .any(|site| site.ray[1] > 0.99 && site.ray[2] == 0.0)
        );
        assert_eq!(sources.edges().next().unwrap(), endpoints);
    }

    #[rstest::rstest]
    #[case::meridian(-150.0)]
    #[case::adjacent_meridian((-150.0_f64).next_up())]
    #[case::off_meridian(-150.0 + 1e-10)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn a_computational_pole_never_becomes_a_semantic_snap_target(
        #[case] longitude: f64,
        #[values(1.0, -1.0)] sign: f64,
    ) {
        let endpoints = [
            Point::new_raw_xy(30.0, sign * 70.0),
            Point::new_raw_xy(longitude, sign * 80.0),
        ];
        let shape = Shape::LineString(LineSeq::segment(endpoints[0], endpoints[1]).unwrap());
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let graph = SphericalGraph::build(&sources).unwrap();
        assert!(matches!(graph.input_fragments(), [SourceFragment::Edge {
            source: 0,
            section: SourceSection::Whole
        }]));
        let edges = fragment_edges(&graph, 0).collect::<Vec<_>>();
        assert_eq!(
            edges.len(),
            1,
            "only actual source incidence can split the carrier"
        );
        let images = graph.original_edge_endpoints(0).unwrap();
        assert!(graph.native.sites().iter().all(|site| {
            !site
                .ray
                .into_iter()
                .zip([0.0, 0.0, sign])
                .all(|(a, b)| crate::geometry::same_topological_coordinate(a, b))
        }));
        assert_eq!(edges[0], images);
        for (node, expected) in images.into_iter().zip(endpoints) {
            assert_eq!(graph.native.sites()[node as usize].coordinates, [
                expected.x, expected.y
            ]);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn an_authored_pole_point_still_nodes_its_original_source_carrier() {
        let shape =
            crate::io::parse_wkt("GEOMETRYCOLLECTION(LINESTRING(30 70,-150 80),POINT(0 90))")
                .unwrap();
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let graph = SphericalGraph::build(&sources).unwrap();
        assert!(
            matches!(graph.input_fragments(), [
                SourceFragment::Edge {
                    source: 0,
                    section: SourceSection::Whole
                },
                SourceFragment::Point { source: 0 }
            ]),
            "the pole belongs to its authored point record"
        );
        let pole = graph
            .native
            .sites()
            .iter()
            .position(|site| {
                site.ray
                    .into_iter()
                    .zip([0.0, 0.0, 1.0])
                    .all(|(a, b)| crate::geometry::same_topological_coordinate(a, b))
            })
            .map(|node| u32::try_from(node).unwrap())
            .expect("the admitted north pole");
        let source_edges = fragment_edges(&graph, 0).collect::<Vec<_>>();
        assert_eq!(source_edges.len(), 2);
        assert!(source_edges.iter().all(|edge| edge.contains(&pole)));
        assert!(!graph.original_edge_endpoints(0).unwrap().contains(&pole));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn original_points_node_linework_without_becoming_original_edges() {
        let shape =
            crate::io::parse_wkt("GEOMETRYCOLLECTION(LINESTRING(-1 0,1 0),POINT(0 0))").unwrap();
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let graph = SphericalGraph::build(&sources).unwrap();
        assert!(matches!(graph.input_fragments(), [
            SourceFragment::Edge {
                source: 0,
                section: SourceSection::Whole
            },
            SourceFragment::Point { source: 0 }
        ]));
        assert_eq!(
            graph
                .native
                .sources()
                .iter()
                .filter(|&&source| source == 0)
                .count(),
            2
        );
        assert_eq!(
            graph
                .native
                .sources()
                .iter()
                .filter(|&&source| source == 1)
                .count(),
            1
        );
        let [point, same] = fragment_edges(&graph, 1).next().unwrap();
        assert_eq!(point, same);
        assert!(fragment_edges(&graph, 0).all(|edge| edge.contains(&point)));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn near_antipodal_splitting_keeps_one_original_source_and_its_conditioned_plane() {
        let shape = Shape::LineString(
            LineSeq::segment(
                Point::new_raw_xy(0.0, 30.0),
                Point::new_raw_xy(180.0, (-30.0_f64).next_up()),
            )
            .unwrap(),
        );
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let graph = SphericalGraph::build(&sources).unwrap();
        assert!(matches!(graph.input_fragments(), [
            SourceFragment::Edge {
                source: 0,
                section: SourceSection::FirstHalf
            },
            SourceFragment::Edge {
                source: 0,
                section: SourceSection::SecondHalf
            }
        ]));
        let midpoint = fragment_edges(&graph, 0)
            .find_map(|[_, end]| {
                fragment_edges(&graph, 1)
                    .any(|[start, _]| end == start)
                    .then(|| &graph.native.rays()[end as usize])
            })
            .expect("the original conditioned halves retain their common midpoint");
        approx::assert_abs_diff_eq!(
            midpoint.coordinates[2],
            30.0_f64.to_radians().cos(),
            epsilon = 16.0 * f64::EPSILON
        );
    }
}
