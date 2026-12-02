//! Operation-local import of one spherical construction into shared graph cells.
//!
//! Exact cube patches have separate computational node/atom identities and use
//! shared CSR and component-host algorithms. Global stitching erases transparent
//! walls/cuts into the semantic world before source-row composition and Boolean
//! selection; chart structure never becomes occupied source geometry.

use std::num::NonZeroU32;

use super::atoms::{AtomGeometry, NativeAtoms};
use super::decomposition::original::OriginalAtlas;
use super::decomposition::{ComputationalCells, CubeSubdivision};
use super::graph::{SourceFragment, SourceSection, SphericalGraph};
use super::points::ChartPoints;
use super::world::WorldCells;
use crate::error::Result;
use crate::geometry::GeometryErrorKind;
use crate::geometry::arrangement::{IndexedTopology, indexed_topology_from_edges_with_work};
use crate::geometry::graph::{
    GlobalFaces, RayAxis, RayPointsWithWork, compare_classified_departures_with_work,
    departure_half_with_work, graph_global_faces_with_work,
};
use crate::geometry::ordinates::{OriginalValueId, OriginalValueSite};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::work::{Unmetered, Work};

/// A bounded face in one scaffold chart. Local face zero is the planar
/// outside and has no slot in that chart's stitched face map.
#[derive(Clone, Copy, Debug)]
pub(super) struct InteriorChartFace(NonZeroU32);

impl InteriorChartFace {
    /// Admit a local face, declining the scaffold's planar outside.
    pub(super) fn from_local(face: u32) -> Option<Self> {
        NonZeroU32::new(face).map(Self)
    }

    /// Resolve through the face map of the chart that supplied this ID.
    #[expect(
        clippy::indexing_slicing,
        reason = "each local bounded face has one co-issued stitched face slot"
    )]
    pub(super) const fn in_world(self, chart_faces: &[u32]) -> u32 {
        chart_faces[self.0.get().wrapping_sub(1) as usize]
    }
}

/// One chart's local embedding, bound to computational subdivision incidence.
pub(super) struct ChartCells {
    /// Computational global node IDs indexed by local node ID.
    pub(super) world_nodes: Vec<u32>,
    /// Local endpoint pairs indexed by local edge ID.
    pub(super) edges: Vec<[u32; 2]>,
    /// Canonical computational atom IDs indexed by the same local edge ID.
    pub(super) atom_ids: Vec<u32>,
    /// Cyclic CSR incidence within this chart.
    pub(super) topology: IndexedTopology,
    /// Local edge ordinal for each directed departure slot.
    pub(super) edge_of_slot: Vec<u32>,
    /// Face identities after linking disconnected local boundary walks.
    pub(super) faces: GlobalFaces,
    /// Linked chart face on the interior side of the native scaffold seed.
    pub(super) seed_face: InteriorChartFace,
}

impl ChartCells {
    /// Computational node behind an admitted local port.
    #[expect(
        clippy::indexing_slicing,
        reason = "patch ports are issued densely in the local-to-world node column"
    )]
    pub(super) fn world_node(&self, port: u32) -> u32 {
        self.world_nodes[port as usize]
    }

    /// Original local endpoint order for an admitted chart edge.
    #[expect(
        clippy::indexing_slicing,
        reason = "chart edge ordinals index the issuing endpoint column"
    )]
    pub(super) fn edge_ports(&self, span: usize) -> [u32; 2] {
        self.edges[span]
    }

    /// Linked chart face containing this native departure's left walk.
    #[expect(
        clippy::indexing_slicing,
        reason = "CSR departures retain walk IDs in this same chart's face census"
    )]
    pub(super) fn local_face_at_slot(&self, slot: usize) -> u32 {
        self.faces.walk_faces[self.topology.face_of[slot] as usize]
    }

    /// Recover the chart face east of a left ray hit, charging the predicate and fan walk.
    pub(super) fn face_at_left_hit_with_work(
        &self,
        points: &impl RayPointsWithWork,
        hit: usize,
        reflected: bool,
        work: &mut impl Work,
    ) -> Result<Option<InteriorChartFace>> {
        let [a, b] = self.edge_ports(hit);
        let upward = points
            .compare_axis_with_work(a, b, RayAxis::Y, work)?
            .is_lt();
        self.face_east_of_hit([a, b], hit, upward == reflected, work)
    }

    /// A chart departure names both its target site and its issuing local edge.
    #[expect(
        clippy::indexing_slicing,
        reason = "node-slot ranges address both columns built by this same CSR topology"
    )]
    fn slot_matches(&self, slot: usize, target: u32, edge: usize) -> bool {
        self.topology.targets[slot] == target && self.edge_of_slot[slot] as usize == edge
    }

    pub(super) fn face_east_of_hit(
        &self,
        [a, b]: [u32; 2],
        hit: usize,
        forward: bool,
        work: &mut impl Work,
    ) -> Result<Option<InteriorChartFace>> {
        let [origin, target] = if forward { [a, b] } else { [b, a] };
        let mut found = None;
        for slot in self.topology.node_slots(origin as usize) {
            work.charge_into_error(1)?;
            if self.slot_matches(slot, target, hit) {
                found = Some(slot);
                break;
            }
        }
        let slot = found.expect("a source chart edge retains its directed departure");
        let local = self.local_face_at_slot(slot);
        Ok(InteriorChartFace::from_local(local))
    }

    /// Import a transparent exact subdivision; semantic identities remain outside.
    pub(super) fn from_subdivision(
        subdivision: &CubeSubdivision,
        atoms: &NativeAtoms,
        face: super::decomposition::CubeFace,
        face_mask: u16,
    ) -> Result<Self> {
        Self::from_atoms(atoms, face, face_mask, &mut Unmetered, |nodes| {
            ChartPoints::from_cuts(face, &subdivision.nodes, nodes)
        })
    }

    /// Import one face's settled atoms with its exact geometry provider. This
    /// owns the local/global identity maps for both cube geometry instantiations.
    pub(super) fn from_atoms<P: RayPointsWithWork>(
        atoms: &NativeAtoms,
        face: super::decomposition::CubeFace,
        face_mask: u16,
        work: &mut impl Work,
        points: impl FnOnce(&[u32]) -> Result<P>,
    ) -> Result<Self> {
        let selected = || {
            atoms
                .atoms()
                .iter()
                .enumerate()
                .filter(|(_, atom)| atom.faces & face_mask != 0)
        };
        work.charge_product_into_error(atoms.atoms().len(), 2)?;
        let mut count = 0_usize;
        let mut world_nodes = selected()
            .flat_map(|(_, atom)| {
                // At most one chart span per selected canonical atom.
                count =
                    count.wrapping_add(usize::from(matches!(atom.geometry, AtomGeometry::Span(_))));
                atom.geometry.nodes().iter().copied()
            })
            .collect::<Vec<_>>();
        let levels = world_nodes.len().bit_width();
        work.charge_product_into_error(world_nodes.len(), levels as usize + 1)?;
        world_nodes.sort_unstable();
        world_nodes.dedup();
        let local = |node| {
            u32::try_from(world_nodes.binary_search(&node).expect("selected cut node"))
                .expect("admitted computational node count")
        };
        work.charge_product_into_error(atoms.atoms().len(), 2)?;
        work.charge_product_into_error(count, 2)?;
        let mut edges = Vec::with_capacity(count);
        let mut atom_ids = Vec::with_capacity(count);
        for (atom, record) in selected() {
            if let AtomGeometry::Span(nodes) = record.geometry {
                work.charge_product_into_error(levels as usize, 2)?;
                edges.push(nodes.map(local));
                atom_ids.push(
                    u32::try_from(atom).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
                );
            }
        }
        work.charge_product_into_error(world_nodes.len(), 1)?;
        let points = points(&world_nodes)?;
        Self::from_settled(world_nodes, edges, atom_ids, &points, face.seed, true, work)
    }
    /// Materialize settled chart incidence on the existing spherical cell owner.
    ///
    /// The producer has rejected unknown contacts. `seed` is an actual directed
    /// scaffold edge with the chart interior on its left; only inside-chart
    /// faces participate in the global spherical stitching.
    pub(super) fn from_known(
        world_nodes: Vec<u32>,
        edges: Vec<[u32; 2]>,
        atom_ids: Vec<u32>,
        points: &impl RayPointsWithWork,
        seed: [u32; 2],
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::from_settled(world_nodes, edges, atom_ids, points, seed, false, work)
    }

    fn from_settled(
        world_nodes: Vec<u32>,
        edges: Vec<[u32; 2]>,
        atom_ids: Vec<u32>,
        points: &impl RayPointsWithWork,
        seed: [u32; 2],
        enclosing_cube: bool,
        work: &mut impl Work,
    ) -> Result<Self> {
        let (topology, edge_of_slot) = {
            // Both fan rows use the same settled chart edge. Evaluate its
            // half-plane once, and reverse the result at its other endpoint.
            work.charge_product_into_error(edges.len(), 1)?;
            let mut halves = vec![None; edges.len()];
            indexed_topology_from_edges_with_work(
                world_nodes.len(),
                &edges,
                work,
                |origin, left, right, work| {
                    work.charge_into_error(4)?;
                    let mut departure = |edge: usize, work: &mut _| -> Result<_> {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the comparison receives admitted ordinals in these aligned edges and cached halves"
                        )]
                        let ([a, b], cached) = (edges[edge], &mut halves[edge]);
                        let half = if let Some(half) = *cached {
                            half
                        } else {
                            let half = departure_half_with_work(points, a, b, work)?;
                            *cached = Some(half);
                            half
                        };
                        Ok(if a == origin {
                            (b, half)
                        } else {
                            (a, half.reverse())
                        })
                    };
                    let (left, left_half) = departure(left, work)?;
                    let (right, right_half) = departure(right, work)?;
                    compare_classified_departures_with_work(
                        points,
                        [origin, left, right],
                        [left_half, right_half],
                        work,
                    )
                },
            )?
        };
        let [a, b] = seed.map(|world| {
            u32::try_from(
                world_nodes
                    .binary_search(&world)
                    .expect("the scaffold seed belongs to its chart"),
            )
            .expect("admitted native chart node width")
        });
        let mut slots = topology.node_slots(a as usize);
        work.charge_product_into_error(slots.len(), 1)?;
        let slot = slots
            .find(|&slot| topology.targets.get(slot) == Some(&b))
            .expect("the noded scaffold seed is a directed chart edge");
        #[expect(
            clippy::indexing_slicing,
            reason = "the seed slot was found in a departure row of this same topology"
        )]
        let outside_seed = enclosing_cube.then(|| topology.twins[slot] as usize);
        let faces = graph_global_faces_with_work(
            points,
            &topology,
            edges.len(),
            |edge| Ok(*edges.get(edge).expect("face edge IDs belong to this chart")),
            &edge_of_slot,
            outside_seed,
            work,
        )?;
        let walk = *topology
            .face_of
            .get(slot)
            .expect("seed edge has a left face walk");
        let seed_face = *faces
            .walk_faces
            .get(walk as usize)
            .expect("seed walk has a global face");
        let seed_face = InteriorChartFace::from_local(seed_face)
            .ok_or_else(|| GeometryErrorKind::message("a scaffold seed faces outside its chart"))?;
        Ok(Self {
            world_nodes,
            edges,
            atom_ids,
            topology,
            edge_of_slot,
            faces,
            seed_face,
        })
    }
}

/// One operation's original sources and imported native chart embeddings.
///
/// This owner is thread-local to the native operation. Result geometry does not
/// retain it or gain hidden source/constructed-coordinate state.
pub(super) struct SphericalCells {
    /// Original interpretation, coordinate columns and optional attribute weights.
    pub(super) sources: SourceCatalog,
    /// The one source construction shared by every chart.
    pub(super) graph: SphericalGraph,
    /// Canonical incidence with all directed native occurrences retained.
    pub(super) atoms: NativeAtoms,
    /// Local embeddings in the native bridge's cube-face order.
    pub(super) charts: Vec<ChartCells>,
    /// Exact chart-only cuts, never semantic sites or field records.
    pub(super) computation: ComputationalCells,
    /// Shared span sides and node sectors across all chart boundaries.
    pub(super) world: WorldCells,
}

/// Original records bound to their settled semantic and computational cells.
///
/// The atlas owns all event, span, and face identities. Borrowed selections
/// and numerical output coordinates cannot change that construction.
pub(in crate::geometry) struct OriginalCells {
    pub(super) sources: SourceCatalog,
    pub(super) atlas: OriginalAtlas,
}

impl OriginalCells {
    pub(super) fn build(sources: SourceCatalog) -> Result<Self> {
        let atlas = OriginalAtlas::build(&sources, &mut Unmetered)?;
        Ok(Self { sources, atlas })
    }

    /// Input occurrences of a semantic carrier and whether each follows the
    /// requested dart. The binding lends the authored root and input ends
    /// from these same events.
    pub(super) fn span_bindings(
        &self,
        dart: u32,
    ) -> impl Iterator<Item = (super::selected_complex::SphericalSourceBinding<'_>, bool)> {
        self.support_cells().span_bindings(dart)
    }
}

impl SphericalCells {
    /// Original coordinate and ray for a node issued by the admitted native graph.
    #[expect(
        clippy::indexing_slicing,
        reason = "support and emitted layout nodes use this same admitted native site bank"
    )]
    pub(super) fn admitted_site(&self, node: u32) -> &gometry_spherical_sys::Site {
        &self.graph.native.sites()[node as usize]
    }

    /// Visit linear atoms with their ordered unique ordinary-line/point rows.
    ///
    /// Each pair occurs once regardless of repeated logical occurrences, native
    /// fragments or directed duplicates. Even line multiplicity retains support;
    /// only its boundary endpoints use parity. Collapsed line fragments remain
    /// point support. Rings and scaffold incidence contribute nothing here.
    /// Polygon absorption belongs to the subsequent composed row product.
    /// The callback borrows a nonempty operation-scratch row slice.
    #[cfg(test)]
    pub(super) fn for_each_linear_atom_rows(&self, visit: impl FnMut(usize, &[usize])) {
        linear_atom_rows(
            &self.sources,
            &self.atoms,
            |id| self.graph.occurrence_fragments(id),
            visit,
        );
    }

    #[cfg(test)]
    pub(super) fn line_boundary_rows(&self) -> Vec<(u32, usize)> {
        line_boundary_rows(&self.sources, |edge| {
            self.graph
                .original_edge_endpoints(edge)
                .expect("original edge")
        })
    }
}

#[cfg(test)]
pub(super) fn linear_atom_rows<I: Iterator<Item = SourceFragment>>(
    sources: &SourceCatalog,
    atoms: &NativeAtoms,
    fragments: impl Fn(u32) -> I,
    mut visit: impl FnMut(usize, &[usize]),
) {
    linear_atom_rows_with_work(
        sources,
        atoms,
        fragments,
        |atom, rows, _| {
            visit(atom, rows);
            Ok(())
        },
        &mut Unmetered,
    )
    .expect("unmetered line rows");
}

pub(super) fn linear_atom_rows_with_work<I: Iterator<Item = SourceFragment>, W: Work>(
    sources: &SourceCatalog,
    atoms: &NativeAtoms,
    fragments: impl Fn(u32) -> I,
    mut visit: impl FnMut(usize, &[usize], &mut W) -> Result<()>,
    work: &mut W,
) -> Result<()> {
    let mut rows = Vec::new();
    for (index, atom) in atoms.atoms().iter().enumerate() {
        work.charge_into_error(1)?;
        rows.clear();
        for fragment in atoms.occurrences(atom).iter().flat_map(|&id| fragments(id)) {
            work.charge_into_error(1)?;
            match fragment {
                SourceFragment::Point { source } => {
                    rows.push(
                        sources
                            .points
                            .get(source)
                            .expect("point fragments name retained original point records")
                            .row,
                    );
                },
                SourceFragment::Edge { source, .. } => {
                    let (_, path) = sources
                        .original_edge_path(source)
                        .expect("native fragments retain their original edge owner");
                    if let SourcePathKind::Line { row, .. } = path.kind {
                        rows.push(row);
                    }
                },
            }
        }
        let levels = rows.len().bit_width();
        work.charge_product_into_error(rows.len(), levels as usize + 1)?;
        rows.sort_unstable();
        rows.dedup();
        if !rows.is_empty() {
            visit(index, &rows, work)?;
        }
    }
    Ok(())
}

/// Ordinary line-boundary memberships in native-node/operand-row order.
///
/// Original path occurrences contribute modulo two after their endpoint
/// images are identified. A closed or collapsed path can therefore cancel
/// its own endpoints. Ring records, construction splits and explicit points
/// do not create ordinary line endpoints. Polygon absorption belongs to the
/// composed row support, not this original-line product.
#[cfg(test)]
pub(super) fn line_boundary_rows(
    sources: &SourceCatalog,
    ends: impl Fn(usize) -> [u32; 2],
) -> Vec<(u32, usize)> {
    line_boundary_rows_with_work(sources, ends, &mut Unmetered).expect("unmetered line boundaries")
}

pub(super) fn line_boundary_rows_with_work(
    sources: &SourceCatalog,
    ends: impl Fn(usize) -> [u32; 2],
    work: &mut impl Work,
) -> Result<Vec<(u32, usize)>> {
    let lines = || {
        sources.paths.iter().filter_map(|path| {
            if let SourcePathKind::Line {
                row,
                endpoint_odd: true,
            } = path.kind
                && !path.edges.is_empty()
            {
                Some((path, row))
            } else {
                None
            }
        })
    };
    // Every nonempty path contributes at least one admitted native input.
    // Twice the native int32 input count fits usize on supported targets.
    work.charge_product_into_error(sources.paths.len(), 2)?;
    let count = lines().count().wrapping_mul(2);
    let levels = count.bit_width();
    work.charge_product_into_error(count, levels as usize + 2)?;
    let mut rows = Vec::with_capacity(count);
    for (path, row) in lines() {
        let [start, _] = ends(path.edges.start);
        let [_, end] = ends(path.edges.end.wrapping_sub(1));
        rows.extend_from_slice(&[(start, row), (end, row)]);
    }
    rows.sort_unstable();
    // Compact odd runs in place. Writes stay before the unread suffix, so
    // its sorted run boundaries remain valid throughout compaction.
    let mut read = 0_usize;
    let mut written = 0_usize;
    while let Some(&key) = rows.get(read) {
        work.charge_product_into_error(levels as usize, 1)?;
        let run = rows
            .get(read..)
            .expect("the current membership belongs to this suffix")
            .partition_point(|&item| item == key);
        if !run.is_multiple_of(2) {
            *rows
                .get_mut(written)
                .expect("compaction writes within the consumed prefix") = key;
            written = written.wrapping_add(1);
        }
        read = read.wrapping_add(run);
    }
    rows.truncate(written);
    Ok(rows)
}

impl SphericalCells {
    /// Visit each stored original vertex's actual native image once.
    ///
    /// Record identities come from the shared catalog. Ring closing storage
    /// names vertex zero and is not another record. Native splits contribute no
    /// original vertex, while distinct records that collapse to one native node
    /// remain distinct. This assignment alone does not establish eligibility
    /// for a selected output or fold logical occurrence weights.
    pub(super) fn for_each_original_vertex(&self, mut visit: impl FnMut(u32, OriginalValueId)) {
        let mut paths = self.sources.paths.iter().enumerate().peekable();
        for (fragment, [start, end]) in self.graph.inputs() {
            match fragment {
                SourceFragment::Point { source } => {
                    let point = self
                        .sources
                        .points
                        .get(source)
                        .expect("point fragment belongs to the source catalog");
                    visit(start, OriginalValueId {
                        record: point.record,
                        site: OriginalValueSite::Vertex(point.vertex),
                    });
                },
                SourceFragment::Edge { source, section } => {
                    while paths
                        .peek()
                        .is_some_and(|(_, path)| path.edges.end <= source)
                    {
                        paths.next();
                    }
                    let &(_, path) = paths
                        .peek()
                        .expect("original edge ordinals follow their retained source paths");
                    if matches!(section, SourceSection::Whole | SourceSection::FirstHalf) {
                        visit(start, OriginalValueId {
                            record: path.record,
                            site: OriginalValueSite::Vertex(path.endpoint_vertex(source, false)),
                        });
                    }
                    if matches!(section, SourceSection::Whole | SourceSection::SecondHalf)
                        && source.wrapping_add(1) == path.edges.end
                        && matches!(path.kind, SourcePathKind::Line { .. })
                    {
                        visit(end, OriginalValueId {
                            record: path.record,
                            site: OriginalValueSite::Vertex(path.endpoint_vertex(source, true)),
                        });
                    }
                },
            }
        }
    }

    /// Construct once and import all six patches without another noder.
    pub(super) fn build(sources: SourceCatalog) -> Result<Self> {
        let graph = SphericalGraph::build(&sources)?;
        let (atoms, computation, charts, world) = import_native_cells(&graph.native)?;
        Ok(Self {
            sources,
            graph,
            atoms,
            charts,
            computation,
            world,
        })
    }
}

/// Import native incidence independently of original records or derived labels.
///
/// Both source and comparison constructions use these same encoded rays, cube
/// face hosts and world sewing. No source factory or second noder runs here.
pub(super) fn import_native_cells(
    graph: &gometry_spherical_sys::ConstructionGraph,
) -> Result<(NativeAtoms, ComputationalCells, Vec<ChartCells>, WorldCells)> {
    let atoms = NativeAtoms::build(graph);
    let (computation, charts, world) = ComputationalCells::build(graph, &atoms)?;
    Ok((atoms, computation, charts, world))
}

impl crate::HeapSize for ChartCells {
    fn heap_bytes(&self) -> usize {
        self.world_nodes
            .heap_bytes()
            .saturating_add(self.edges.heap_bytes())
            .saturating_add(self.atom_ids.heap_bytes())
            .saturating_add(self.topology.heap_bytes())
            .saturating_add(self.edge_of_slot.heap_bytes())
            .saturating_add(self.faces.heap_bytes())
    }
}

impl crate::HeapSize for OriginalCells {
    fn heap_bytes(&self) -> usize {
        self.sources
            .heap_bytes()
            .saturating_add(self.atlas.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordinateAxes, GeometryKind, Polygon, Shape};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn structural_chart_cells_do_not_manufacture_original_source_support() {
        let rows = [
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
            Shape::Polygon(Polygon::full()),
        ];
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let cells = SphericalCells::build(sources).unwrap();
        cells.for_each_original_vertex(|_, _| {
            panic!("Full and Empty have no original vertex records");
        });
        cells.for_each_linear_atom_rows(|_, _| {
            panic!("Full and Empty have no ordinary-line or explicit-point records");
        });
        assert!(cells.line_boundary_rows().is_empty());
        assert_eq!(cells.sources.row_count, 2);
        assert_eq!(cells.sources.polygons.len(), 1);
        assert!(cells.atoms.atoms().is_empty());
        assert!(cells.graph.native.sources().is_empty());
        assert!(cells.graph.native.sites().is_empty());
        assert!(cells.world.darts().is_empty());
        assert_eq!(
            cells.world.face_count(),
            1,
            "no source boundary divides the sphere"
        );
        assert!(
            cells
                .world
                .chart_faces
                .iter()
                .flatten()
                .all(|&face| face == 0)
        );
        assert!(cells.world.point_hosts.is_empty());
        assert!(!cells.computation.subdivision.pieces.is_empty());
        assert!(cells.computation.subdivision.pieces.iter().all(|piece| {
            matches!(piece.origin, super::super::decomposition::PieceOrigin::Wall)
        }));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn original_vertex_images_exclude_splits_and_ring_closure_without_deduplicating_records() {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};

        // This first encoding actually needs original-source conditioning; a
        // defined 179-degree minor arc remains whole.
        let line = crate::io::parse_wkt(&format!(
            "LINESTRING ZM(0 30 10 100,180 {} 20 200)",
            (-30.0_f64).next_up(),
        ))
        .unwrap();
        let closed_line =
            crate::io::parse_wkt("LINESTRING ZM(5 0 30 300,6 0 40 400,5 0 50 500)").unwrap();
        let Shape::Polygon(raw) =
            crate::io::parse_wkt("POLYGON ZM((0 10 60 -0,2 10 70 700,1 11 80 800,0 10 60 0))")
                .unwrap()
        else {
            panic!("the fixture is a polygon");
        };
        let polygon = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ));
        let point = crate::io::parse_wkt("POINT ZM(0 30 90 900)").unwrap();
        let rows = [line, closed_line, polygon, point];
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let cells = SphericalCells::build(sources).unwrap();
        let mut records = Vec::new();
        let mut values = Vec::new();
        cells.for_each_original_vertex(|node, id| {
            let OriginalValueSite::Vertex(vertex) = id.site else {
                panic!("original vertices cannot acquire constructed-event identities");
            };
            records.push((node, id.record, vertex));
            let value = cells.sources.original_vertex_value(id).unwrap();
            values.push((value.z.unwrap(), value.m.unwrap().value.to_bits()));
        });
        assert_eq!(values, [
            (10.0, 100.0_f64.to_bits()),
            (20.0, 200.0_f64.to_bits()),
            (30.0, 300.0_f64.to_bits()),
            (40.0, 400.0_f64.to_bits()),
            (50.0, 500.0_f64.to_bits()),
            (60.0, (-0.0_f64).to_bits()),
            (70.0, 700.0_f64.to_bits()),
            (80.0, 800.0_f64.to_bits()),
            (90.0, 900.0_f64.to_bits()),
        ]);
        assert_eq!(
            records
                .iter()
                .map(|&(_, path, vertex)| (path, vertex))
                .collect::<Vec<_>>(),
            [
                (0, 0),
                (0, 1),
                (1, 0),
                (1, 1),
                (1, 2),
                (2, 0),
                (2, 1),
                (2, 2),
                (3, 0)
            ]
        );
        let node = |path, vertex| {
            records
                .iter()
                .find(|&&(_, original_path, original_vertex)| {
                    original_path == path && original_vertex == vertex
                })
                .unwrap()
                .0
        };
        assert_eq!(node(0, 0), node(3, 0));
        assert_eq!(node(1, 0), node(1, 2));
        let mut boundaries = vec![(node(0, 0), 0), (node(0, 1), 0)];
        boundaries.sort_unstable();
        assert_eq!(cells.line_boundary_rows(), boundaries);
        let midpoint = cells
            .graph
            .input_fragments()
            .iter()
            .zip(cells.graph.native.input_endpoints())
            .find_map(|(fragment, ends)| {
                matches!(fragment, SourceFragment::Edge {
                    section: SourceSection::FirstHalf,
                    ..
                })
                .then_some(ends.endpoints[1])
            })
            .expect("the long original edge actually has conditioned halves");
        assert!(records.iter().all(|&(node, ..)| node != midpoint));
        assert!(cells.sources.paths.iter().all(|path| {
            path.weight
                .as_ref()
                .is_some_and(crate::geometry::ExactDyadic::is_one)
        }));
    }

    #[rstest::rstest]
    #[case::even_shared_occurrences(2, false)]
    #[case::odd_shared_occurrences(3, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn native_line_boundary_uses_original_occurrence_parity(
        #[case] count: usize,
        #[case] odd: bool,
    ) {
        let line = crate::io::parse_wkt("LINESTRING(0 0,179 0)").unwrap();
        let leaf = Shape::geometry_collection(vec![line]).unwrap();
        let shape = Shape::geometry_collection(vec![leaf; count]).unwrap();
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(&shape),
            CoordinateAxes::XY,
        )
        .unwrap();
        let cells = SphericalCells::build(sources).unwrap();
        assert_eq!(cells.sources.paths.len(), 1);
        assert!(cells.sources.paths[0].weight.is_none());
        let mut vertices = Vec::new();
        cells.for_each_original_vertex(|node, _| vertices.push((node, 0)));
        assert_eq!(vertices.len(), 2);
        vertices.sort_unstable();
        assert_eq!(
            cells.line_boundary_rows(),
            if odd { vertices } else { vec![] }
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn native_line_boundary_cancels_joined_and_aliased_endpoints_within_each_row() {
        let first = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING(0 0,1 0),LINESTRING(1 0,2 0),LINESTRING(5 0,365 0))",
        )
        .unwrap();
        let second = crate::io::parse_wkt("LINESTRING(1 0,3 0)").unwrap();
        let rows = [first, second];
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let cells = SphericalCells::build(sources).unwrap();
        let mut vertices = Vec::new();
        cells.for_each_original_vertex(|node, id| {
            let OriginalValueSite::Vertex(vertex) = id.site else {
                panic!("a literal binding has an original vertex identity");
            };
            vertices.push((id.record, vertex, node));
        });
        let node = |path, vertex| {
            vertices
                .iter()
                .find(|&&(p, v, _)| p == path && v == vertex)
                .unwrap()
                .2
        };
        assert_eq!(node(0, 1), node(1, 0));
        assert_eq!(node(2, 0), node(2, 1));
        assert_eq!(node(3, 0), node(1, 0));
        let mut expected = vec![
            (node(0, 0), 0),
            (node(1, 1), 0),
            (node(3, 0), 1),
            (node(3, 1), 1),
        ];
        expected.sort_unstable();
        assert_eq!(cells.line_boundary_rows(), expected);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn linear_atom_rows_keep_even_lines_and_collapsed_points_without_ring_support() {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};

        let line = crate::io::parse_wkt("LINESTRING(1 1,2 1)").unwrap();
        let shared = Shape::geometry_collection(vec![line]).unwrap();
        let repeated = Shape::geometry_collection(vec![shared.clone(), shared]).unwrap();
        let reversed = crate::io::parse_wkt("LINESTRING(2 1,1 1)").unwrap();
        let collapsed = crate::io::parse_wkt("LINESTRING(5 5,5 5)").unwrap();
        let point = crate::io::parse_wkt("POINT(5 5)").unwrap();
        let Shape::Polygon(raw) = crate::io::parse_wkt("POLYGON((1 1,2 1,1 2,1 1))").unwrap()
        else {
            panic!("the fixture is a polygon");
        };
        let polygon = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ));
        let rows = [repeated, reversed, collapsed, point, polygon];
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let cells = SphericalCells::build(sources).unwrap();
        let mut line_nodes = cells.graph.original_edge_endpoints(0).unwrap();
        line_nodes.sort_unstable();
        let [point_node, point_end] = cells.graph.original_edge_endpoints(2).unwrap();
        assert_eq!(point_node, point_end);
        let mut memberships = Vec::new();
        cells.for_each_linear_atom_rows(|atom, rows| {
            for &row in rows {
                memberships.push((cells.atoms.atom(atom).geometry.nodes().to_vec(), row));
            }
        });
        memberships.sort_unstable();
        let mut expected = vec![
            (line_nodes.to_vec(), 0),
            (line_nodes.to_vec(), 1),
            (vec![point_node], 2),
            (vec![point_node], 3),
        ];
        expected.sort_unstable();
        assert_eq!(memberships, expected);
        let mut boundaries = line_nodes.map(|node| (node, 1)).to_vec();
        boundaries.sort_unstable();
        assert_eq!(cells.line_boundary_rows(), boundaries);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn coalesced_original_point_records_use_compact_logical_weights() {
        use crate::geometry::ordinates::resolve_original_values;

        let repeat = |point, doublings| {
            let leaf = Shape::geometry_collection(vec![Shape::Point(point)]).unwrap();
            // A four-way shared reference supplies two doublings at one level,
            // leaving room for the single stored leaf within depth 128.
            let mut shared = Shape::geometry_collection(vec![leaf; 4]).unwrap();
            for _ in 2..doublings {
                shared = Shape::geometry_collection(vec![shared.clone(), shared]).unwrap();
            }
            shared
        };
        let first = repeat(
            crate::geometry::Point::new_raw_axes(
                0.0,
                0.0,
                crate::geometry::ZOrdinate(Some(0.0)),
                crate::geometry::MOrdinate(None),
            ),
            128,
        );
        let second = repeat(
            crate::geometry::Point::new_raw_axes(
                360.0,
                0.0,
                crate::geometry::ZOrdinate(Some(90.0)),
                crate::geometry::MOrdinate(None),
            ),
            127,
        );
        let rows = [first, second];
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XYZ,
        )
        .unwrap();
        assert!(sources.paths.is_empty());
        assert_eq!(sources.points.len(), 2);
        let cells = SphericalCells::build(sources).unwrap();
        let mut nodes = Vec::new();
        let mut values = Vec::new();
        cells.for_each_original_vertex(|node, id| {
            nodes.push(node);
            values.push(cells.sources.original_vertex_value(id).unwrap());
        });
        let [first, second] = nodes.as_slice() else {
            panic!("logical collection multiplicity does not expand native vertex records");
        };
        assert_eq!(first, second);
        let (z, m) = resolve_original_values(&mut values, CoordinateAxes::XYZ, |record| {
            cells.sources.original_record_weight(record)
        })
        .unwrap();
        assert_eq!(z.0, Some(30.0));
        assert_eq!(m.0, None);
    }
}
