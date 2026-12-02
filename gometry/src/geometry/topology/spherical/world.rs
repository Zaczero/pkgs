//! Global spherical incidence assembled from the bounded chart face walks.
//!
//! Scaffold edges remain temporary cell subdivisions. Closed sources pair their
//! inside-chart departures and discard each local planar outside. Prescribed
//! source cuts instead retain unpaired sides as one explicit exterior. A node's
//! sectors include every incident chart before selection; joining requires no
//! new geometric fan sort or face walk.

use super::atoms::{Atom, AtomGeometry, NativeAtoms};
use super::cells::{ChartCells, InteriorChartFace};
use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;
use crate::geometry::arrangement::IndexedTopology;
use crate::geometry::graph::{DartIncidence, FaceDual, directed_nodes};
use crate::work::Work;

/// Directed ordinal of an admitted world span in the flattened departure table.
/// Each allocated span owns exactly two darts, so their indices fit in usize.
pub(super) const fn world_dart(span: usize, reversed: bool) -> usize {
    span.wrapping_mul(2) | reversed as usize
}

/// A directed span with its world face on the left.
pub(super) struct FaceDart {
    /// World face; zero is ordinary for closed sources and exterior for open views.
    pub(super) face: u32,
    /// Next departure along the same local boundary walk.
    pub(super) next: u32,
}

/// A source point atom with no incident span and its containing world face.
pub(super) struct PointHost {
    pub(super) node: u32,
    pub(super) face: u32,
}

/// Joined cell incidence, independent of operand occupancy.
pub(super) struct WorldCells {
    /// Cardinality of this frozen world's face namespace.
    face_count: usize,
    /// Local bounded-face to world-face maps; semantic faces can span charts.
    /// Local face zero has no world identity.
    pub(super) chart_faces: Vec<Vec<u32>>,
    /// Canonical atom IDs indexed by world span ID, in increasing atom-ID order.
    span_atoms: Vec<u32>,
    /// Paired forward/reverse departures for each world span.
    darts: Vec<[FaceDart; 2]>,
    /// Outgoing darts, grouped by origin; cyclic order comes from twins/next.
    incidence: DartIncidence,
    /// Hosts for actual isolated point atoms, in increasing node order.
    pub(super) point_hosts: Vec<PointHost>,
}

impl WorldCells {
    /// Sorted atom identities, one per admitted departure pair.
    pub(super) fn span_atoms(&self) -> &[u32] {
        &self.span_atoms
    }

    /// Atom ID attached to an admitted world span, in this world's native bank.
    #[expect(
        clippy::indexing_slicing,
        reason = "each admitted world span has a canonical atom ID"
    )]
    pub(super) fn span_atom_id(&self, span: usize) -> u32 {
        self.span_atoms[span]
    }

    /// Read the source atom of a world span from the inventory that issued it.
    pub(super) fn span_atom<'a>(&self, atoms: &'a NativeAtoms, span: usize) -> &'a Atom {
        atoms.atom(self.span_atom_id(span) as usize)
    }

    /// Departures grouped by span, in canonical endpoint order and then reverse.
    pub(super) fn span_darts(&self) -> &[[FaceDart; 2]] {
        &self.darts
    }

    /// Both departures of one admitted world span, in stored forward/reverse order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the world issues exactly one departure pair per admitted span"
    )]
    pub(super) fn span_departures(&self, span: usize) -> &[FaceDart; 2] {
        &self.darts[span]
    }

    /// Incident faces in directed dart / twin order, using this world's dart ID.
    pub(super) fn directed_faces(&self, dart: usize) -> [u32; 2] {
        let [forward, reverse] = self.span_departures(dart / 2);
        if dart & 1 == 0 {
            [forward.face, reverse.face]
        } else {
            [reverse.face, forward.face]
        }
    }

    /// Access a departure issued by this world's span or incidence inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "world darts address the dense paired departure table that issued them"
    )]
    pub(super) fn dart_at(&self, dart: usize) -> &FaceDart {
        &self.darts.as_flattened()[dart]
    }

    /// Directed departures in the world's dense dart-ID order.
    pub(super) fn darts(&self) -> &[FaceDart] {
        self.darts.as_flattened()
    }

    /// Canonical endpoint order of a world span in its own atom inventory.
    pub(super) fn span_nodes(&self, atoms: &NativeAtoms, span: usize) -> [u32; 2] {
        world_span_nodes(atoms, self.span_atom_id(span))
    }

    /// Origin and destination of an admitted directed world departure.
    pub(super) fn departure_nodes(&self, atoms: &NativeAtoms, dart: usize) -> [u32; 2] {
        let [start, end] = self.span_nodes(atoms, dart / 2);
        if dart & 1 == 0 {
            [start, end]
        } else {
            [end, start]
        }
    }

    /// Join shared incidence while retaining the scaffold's face subdivisions.
    pub(super) fn build(
        node_count: usize,
        atoms: &NativeAtoms,
        charts: &[ChartCells],
    ) -> Result<Self> {
        Self::build_with_work(node_count, atoms, charts, &mut crate::work::Unmetered)
    }

    /// Assemble chart darts, world incidence, and hosts on the caller's account.
    pub(super) fn build_with_work(
        node_count: usize,
        atoms: &NativeAtoms,
        charts: &[ChartCells],
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::build_with_boundary(node_count, atoms, charts, false, work)
    }

    /// Join source half-charts after a prescribed cut opens the surface.
    ///
    /// Unpaired inside-chart span sides belong to exterior face zero. Interior
    /// source charts retain their own bounded faces; bank departures acquire
    /// exterior successors from the already-known local face walks.
    /// Every supplied span retains at least one inside-chart side.
    #[cfg(test)]
    pub(super) fn build_open(
        node_count: usize,
        atoms: &NativeAtoms,
        charts: &[ChartCells],
    ) -> Result<Self> {
        Self::build_with_boundary(node_count, atoms, charts, true, &mut crate::work::Unmetered)
    }

    fn build_with_boundary(
        node_count: usize,
        atoms: &NativeAtoms,
        charts: &[ChartCells],
        open: bool,
        work: &mut impl Work,
    ) -> Result<Self> {
        work.charge_product_into_error(charts.len(), 1)?;
        let mut chart_faces = Vec::with_capacity(charts.len());
        let mut face_end = u32::from(open);
        for chart in charts {
            let bounded = chart
                .faces
                .count
                .checked_sub(1)
                .expect("a scaffold chart has a planar outside face");
            let end = face_end
                .checked_add(bounded)
                .ok_or(ResourceError::SizeOverflow)?;
            work.charge_product_into_error(bounded as usize, 1)?;
            chart_faces.push((face_end..end).collect::<Vec<_>>());
            face_end = end;
        }
        work.charge_product_into_error(atoms.atoms().len(), 2)?;
        let span_count = atoms
            .atoms()
            .iter()
            .filter(|atom| matches!(atom.geometry, AtomGeometry::Span(_)))
            .count();
        let slot_count = IndexedTopology::admit_counts(node_count, span_count)?;
        work.charge_product_into_error(span_count, 1)?;
        let mut span_atoms = Vec::with_capacity(span_count);
        for (atom, record) in atoms.atoms().iter().enumerate() {
            if matches!(record.geometry, AtomGeometry::Span(_)) {
                span_atoms.push(u32::try_from(atom).expect("native atom IDs have int32 width"));
            }
        }
        work.charge_product_into_error(slot_count, 2)?;
        let mut pairs = std::iter::repeat_with(|| [None, None])
            .take(span_count)
            .collect::<Vec<[Option<FaceDart>; 2]>>();
        let pending = pairs.as_flattened_mut();
        for (chart, range) in charts.iter().zip(&chart_faces) {
            let dart_for_slot = |slot: u32| {
                let edge = *chart
                    .edge_of_slot
                    .get(slot as usize)
                    .expect("chart slots retain their edge IDs")
                    as usize;
                let atom = chart
                    .atom_ids
                    .get(edge)
                    .expect("chart edges retain atom IDs");
                let span = span_atoms
                    .binary_search(atom)
                    .expect("chart edges are world spans");
                let &[start, _] = chart.edges.get(edge).expect("chart edge endpoints exist");
                let origin = *chart
                    .topology
                    .owners
                    .get(slot as usize)
                    .expect("chart slots have origins");
                u32::try_from(world_dart(span, origin != start))
                    .expect("world dart counts were admitted")
            };
            let binary_levels = span_atoms.len().bit_width();
            for (slot, &walk) in chart.topology.face_of.iter().enumerate() {
                work.charge_into_error(1)?;
                let face = *chart
                    .faces
                    .walk_faces
                    .get(walk as usize)
                    .expect("chart boundary walks have linked faces");
                let Some(face) = InteriorChartFace::from_local(face) else {
                    continue;
                };
                let slot = u32::try_from(slot).expect("chart slots have u32 width");
                work.charge_product_into_error(binary_levels as usize, 2)?;
                let dart = dart_for_slot(slot);
                let next = dart_for_slot(chart.topology.successor_slot(slot));
                let target = pending
                    .get_mut(dart as usize)
                    .expect("world dart IDs belong to the admitted span table");
                if target.is_some() {
                    return Err(GeometryErrorKind::message(
                        "multiple charts claim the same spherical span side",
                    ));
                }
                *target = Some(FaceDart {
                    face: face.in_world(range),
                    next,
                });
            }
        }
        if open {
            work.charge_product_into_error(slot_count, 3)?;
            let mut previous = vec![None; slot_count];
            for (dart, entry) in pending.iter().enumerate() {
                if let Some(entry) = entry {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "inside successors are issued by this admitted world dart census"
                    )]
                    let predecessor = &mut previous[entry.next as usize];
                    *predecessor = Some(u32::try_from(dart).expect("admitted world dart width"));
                }
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "fan rotation stays within the same admitted paired world darts"
            )]
            let predecessor = |departure: u32| previous[departure as usize];
            for (dart, slot) in pending.iter_mut().enumerate() {
                if slot.is_some() {
                    continue;
                }
                let mut departure = u32::try_from(dart).expect("admitted world dart width") ^ 1;
                debug_assert!(
                    predecessor(departure).is_some(),
                    "an open source span retains an inside-chart side"
                );
                // Rotate through the known inside sectors. `previous` remains
                // immutable while exterior sides are filled, so an earlier
                // exterior successor cannot masquerade as an inside sector.
                let mut next = None;
                for _ in 0..slot_count {
                    work.charge_into_error(1)?;
                    if let Some(incoming) = predecessor(departure) {
                        departure = incoming ^ 1;
                    } else {
                        next = Some(departure);
                        break;
                    }
                }
                let next = next.expect("an open boundary fan reaches its next exterior side");
                *slot = Some(FaceDart { face: 0, next });
            }
        }
        let darts = pairs
            .into_iter()
            .map(|pair| {
                pair.map(|dart| {
                    dart.expect("every world span side belongs to a chart or admitted exterior")
                })
            })
            .collect();

        // Count and publish node incidence once. This grouping need not sort a
        // spherical fan: next(twin(dart)) already gives its cyclic predecessor.
        work.charge_product_into_error(node_count.saturating_add(1), 3)?;
        work.charge_product_into_error(slot_count, 3)?;
        let incidence = DartIncidence::from_spans(node_count, &span_atoms, |&atom| {
            world_span_nodes(atoms, atom)
        })?;
        let mut world = Self {
            face_count: face_end as usize,
            chart_faces,
            span_atoms,
            darts,
            incidence,
            point_hosts: Vec::new(),
        };
        let isolated = || {
            atoms.atoms().iter().filter_map(|atom| {
                let AtomGeometry::Point(node) = atom.geometry else {
                    return None;
                };
                world
                    .incident_darts(node)
                    .is_empty()
                    .then_some((atom, node))
            })
        };
        work.charge_product_into_error(atoms.atoms().len(), 2)?;
        let mut point_hosts = Vec::with_capacity(isolated().count());
        for (atom, node) in isolated() {
            let chart_id = atom.faces.trailing_zeros() as usize;
            let chart = charts.get(chart_id).expect("point atoms have a chart");
            let levels = chart.world_nodes.len().bit_width();
            work.charge_product_into_error(levels as usize + 1, 1)?;
            let local = chart
                .world_nodes
                .binary_search(&node)
                .expect("the point belongs to its assigned chart");
            let component = *chart
                .topology
                .component_of
                .get(local)
                .expect("local nodes have component identities");
            let face = *chart
                .faces
                .component_hosts
                .get(component as usize)
                .expect("local components have containing faces");
            let face = InteriorChartFace::from_local(face).ok_or_else(|| {
                GeometryErrorKind::message("an assigned point lies outside its spherical chart")
            })?;
            let range = world
                .chart_faces
                .get(chart_id)
                .expect("every chart has a world face range");
            point_hosts.push(PointHost {
                node,
                face: face.in_world(range),
            });
        }
        world.point_hosts = point_hosts;
        Ok(world)
    }

    /// All sectors at a native node, including those contributed by other charts.
    pub(super) fn incident_darts(&self, node: u32) -> &[u32] {
        self.incidence.outgoing(node)
    }

    /// Build the world face dual, including both sides of structural cuts.
    ///
    /// Unlike a chart's planar outside face, both endpoints of each dual arc
    /// name physical cells. Source windings can therefore cross chart cuts
    /// without identifying unrelated outside-chart regions.
    pub(super) fn face_dual(&self) -> FaceDual {
        let spans = self.span_darts();
        #[expect(
            clippy::indexing_slicing,
            reason = "the dual enumerates exactly the length of this span census"
        )]
        let span_faces = |span: usize| {
            let [forward, reverse] = &spans[span];
            [forward.face, reverse.face]
        };
        FaceDual::from_span_faces(self.face_count(), spans.len(), span_faces)
    }

    /// Number of settled nodes in this world's namespace, including isolated nodes.
    pub(super) const fn node_count(&self) -> usize {
        self.incidence.node_count()
    }

    /// Number of physical faces, after transparent chart subdivisions are joined.
    pub(super) const fn face_count(&self) -> usize {
        self.face_count
    }

    /// Remove purely computational walls and cuts from ordinary source incidence.
    ///
    /// `subdivision` was clipped from these exact semantic atoms. Every carrier
    /// piece therefore maps to one source span; no source geometry is re-noded,
    /// rounded, straightened or otherwise reconstructed here.
    pub(super) fn semantic_quotient<D, P>(
        semantic_nodes: usize,
        semantic: &NativeAtoms,
        subdivision: &super::decomposition::CubeSubdivision<D, P>,
        computational: &NativeAtoms,
        world: &Self,
        work: &mut impl Work,
    ) -> Result<(Self, Vec<u32>)> {
        work.charge_product_into_error(semantic.atoms().len(), 2)?;
        let span_atoms = semantic
            .atoms()
            .iter()
            .enumerate()
            .filter_map(|(atom, record)| {
                matches!(record.geometry, AtomGeometry::Span(_))
                    .then_some(u32::try_from(atom).expect("admitted semantic atoms"))
            })
            .collect::<Vec<_>>();
        let count = IndexedTopology::admit_counts(semantic_nodes, span_atoms.len())?;
        let parent = |atom: usize, work: &mut _| -> Result<Option<(usize, bool)>> {
            for &piece in computational.occurrences(computational.atom(atom)) {
                Work::charge_into_error(work, 1)?;
                if let Some(parent) = subdivision.semantic_piece(piece as usize) {
                    return Ok(Some(parent));
                }
            }
            Ok(None)
        };
        let mut faces = crate::collections::UnionFind::new_with_work(world.face_count(), work)?;
        work.charge_product_into_error(world.darts().len(), 1)?;
        let mut mappings = vec![None; world.darts().len()];
        // The world construction issues one forward/reverse dart pair per
        // span atom; the output mapping has the same admitted dart extent.
        for ((&atom, [forward, reverse]), [forward_map, reverse_map]) in world
            .span_atoms
            .iter()
            .zip(world.span_darts())
            .zip(mappings.as_chunks_mut::<2>().0)
        {
            work.charge_into_error(1)?;
            if let Some((atom, reversed)) = parent(atom as usize, work)? {
                work.charge_product_into_error(span_atoms.len().bit_width() as usize, 1)?;
                let semantic_span = span_atoms
                    .binary_search(&(atom as u32))
                    .expect("carrier span");
                let forward = u32::try_from(semantic_span.wrapping_mul(2))
                    .expect("admitted semantic dart domain");
                *forward_map = Some(forward | u32::from(reversed));
                *reverse_map = Some(forward | u32::from(!reversed));
            } else {
                faces.union_with_work(forward.face as usize, reverse.face as usize, work)?;
            }
        }
        work.charge_product_into_error(world.face_count(), 1)?;
        let mut ids = crate::collections::try_hash_map()?;
        let mut map_face = Vec::with_capacity(world.face_count());
        for face in 0..world.face_count() {
            work.charge_into_error(1)?;
            let root = faces.find_with_work(face, work)?;
            // The quotient cannot gain faces beyond the admitted world width.
            let next_face = ids.len() as u32;
            let id = *ids.entry(root).or_insert(next_face);
            map_face.push(id);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "every source face used by a dart, host or chart is an admitted input to the quotient"
        )]
        let mapped_face = |face: u32| map_face[face as usize];
        let computational_ends =
            |dart: usize| directed_nodes(|span| world.span_nodes(computational, span), dart as u32);
        #[expect(
            clippy::indexing_slicing,
            reason = "semantic darts are issued only for atom ordinals in this exact span bank"
        )]
        let semantic_ends =
            |dart: u32| directed_nodes(|span| world_span_nodes(semantic, span_atoms[span]), dart);
        work.charge_product_into_error(count, 3)?;
        let mut terminals = vec![[None; 2]; count];
        for (dart, mapping) in mappings.iter().enumerate() {
            work.charge_into_error(1)?;
            if let Some(parent) = mapping {
                let [first, last] = computational_ends(dart);
                let [source_first, source_last] = semantic_ends(*parent);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a mapping names a dart in the semantic carrier census that sized these endpoints"
                )]
                let [start, end] = &mut terminals[*parent as usize];
                if first == source_first {
                    *start = Some(dart);
                }
                if last == source_last {
                    *end = Some(dart);
                }
            }
        }
        let mut darts = Vec::with_capacity(span_atoms.len());
        let mut departure = |[start, end]: [Option<usize>; 2]| -> Result<FaceDart> {
            work.charge_into_error(1)?;
            let start = start.expect("complete semantic carrier has its start");
            let end = end.expect("complete semantic carrier has its end");
            let mut next = world.dart_at(end).next as usize;
            loop {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "computational successors stay in the dart census used to derive the parent map"
                )]
                let parent = mappings[next];
                if let Some(parent) = parent {
                    debug_assert_eq!(
                        computational_ends(next)[0],
                        semantic_ends(parent)[0],
                        "deleting wall departures rotates at the same semantic endpoint",
                    );
                    return Ok(FaceDart {
                        face: mapped_face(world.dart_at(start).face),
                        next: parent,
                    });
                }
                next = world.dart_at(next ^ 1).next as usize;
            }
        };
        for &[forward, reverse] in terminals.as_chunks::<2>().0 {
            darts.push([departure(forward)?, departure(reverse)?]);
        }
        work.charge_product_into_error(semantic_nodes, 3)?;
        work.charge_product_into_error(count, 2)?;
        let incidence = DartIncidence::from_spans(semantic_nodes, &span_atoms, |&atom| {
            world_span_nodes(semantic, atom)
        })?;
        let mut point_hosts = Vec::new();
        let mut computational_hosts = vec![None; semantic_nodes];
        for host in &world.point_hosts {
            work.charge_into_error(1)?;
            if let Some(slot) = computational_hosts.get_mut(host.node as usize) {
                *slot = Some(host.face);
            }
        }
        for atom in semantic.atoms() {
            work.charge_into_error(1)?;
            let AtomGeometry::Point(node) = atom.geometry else {
                continue;
            };
            if !incidence.outgoing(node).is_empty() {
                continue;
            }
            let face = if let Some(&dart) = world.incident_darts(node).first() {
                world.dart_at(dart as usize).face
            } else {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "semantic nodes name this aligned host column, regardless of whether they have incident spans"
                )]
                let host = computational_hosts[node as usize];
                host.expect("isolated semantic point has a computational host")
            };
            point_hosts.push(PointHost {
                node,
                face: mapped_face(face),
            });
        }
        work.charge_product_into_error(world.chart_faces.len(), 1)?;
        let chart_faces = world
            .chart_faces
            .iter()
            .map(|row| {
                work.charge_product_into_error(row.len(), 1)?;
                Ok::<_, crate::error::Error>(row.iter().copied().map(mapped_face).collect())
            })
            .collect::<Result<_>>()?;
        Ok((
            Self {
                face_count: ids.len(),
                chart_faces,
                span_atoms,
                darts,
                incidence,
                point_hosts,
            },
            map_face,
        ))
    }
}

/// Forward endpoints of a span atom admitted to a world inventory.
fn world_span_nodes(atoms: &NativeAtoms, atom: u32) -> [u32; 2] {
    let AtomGeometry::Span(nodes) = atoms.atom(atom as usize).geometry else {
        unreachable!("a world span is a curve atom");
    };
    nodes
}

crate::heapless!(FaceDart, PointHost);

impl crate::HeapSize for WorldCells {
    fn heap_bytes(&self) -> usize {
        self.chart_faces
            .heap_bytes()
            .saturating_add(self.span_atoms.heap_bytes())
            .saturating_add(self.darts.heap_bytes())
            .saturating_add(self.incidence.heap_bytes())
            .saturating_add(self.point_hosts.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ExactRational;
    use crate::geometry::embedding_completion::points::ExactPoints;
    use crate::geometry::topology::ExactChartPoint;
    use crate::work::Unmetered;

    #[test]
    fn open_world_exterior_rotates_across_a_shared_inside_chart_edge() {
        let coordinates = [
            [0.0, 0.0],
            [1.0, 0.0],
            [2.0, 0.0],
            [2.0, 1.0],
            [1.0, 1.0],
            [0.0, 1.0],
        ];
        let ends = [[0, 1], [1, 2], [2, 3], [3, 4], [4, 5], [5, 0], [1, 4]];
        let atoms = NativeAtoms::from_known(&ends, &[1, 2, 2, 2, 1, 1, 3]).unwrap();
        let mut charts = Vec::new();
        for (chart, seed) in [[0, 1], [1, 2]].into_iter().enumerate() {
            let selected = || {
                atoms
                    .atoms()
                    .iter()
                    .enumerate()
                    .filter(|(_, atom)| atom.faces & (1 << chart) != 0)
            };
            let mut nodes = Vec::new();
            for (_, atom) in selected() {
                nodes.extend_from_slice(atom.geometry.nodes());
            }
            nodes.sort_unstable();
            nodes.dedup();
            let points = ExactPoints::from_exact(
                nodes
                    .iter()
                    .map(|&node| {
                        let [x, y] = coordinates[node as usize];
                        ExactChartPoint::from_rationals(
                            ExactRational::from_f64(x),
                            ExactRational::from_f64(y),
                        )
                    })
                    .collect(),
                &mut Unmetered,
            )
            .unwrap();
            let mut edges = Vec::new();
            let mut ids = Vec::new();
            for (atom, record) in selected() {
                if let AtomGeometry::Span(ends) = record.geometry {
                    edges.push(
                        ends.map(|node| {
                            u32::try_from(nodes.binary_search(&node).unwrap()).unwrap()
                        }),
                    );
                    ids.push(u32::try_from(atom).unwrap());
                }
            }
            charts.push(
                ChartCells::from_known(nodes, edges, ids, &points, seed, &mut Unmetered).unwrap(),
            );
        }
        let world = WorldCells::build_open(coordinates.len(), &atoms, &charts).unwrap();
        let seed_faces: Vec<_> = charts
            .iter()
            .zip(&world.chart_faces)
            .map(|(chart, faces)| chart.seed_face.in_world(faces))
            .collect();
        assert_eq!(
            seed_faces,
            [1, 2],
            "local face IDs resolve in their own charts"
        );
        let shared = world
            .span_atoms
            .iter()
            .position(|&atom| {
                matches!(
                    atoms.atom(atom as usize).geometry,
                    AtomGeometry::Span([1, 4])
                )
            })
            .unwrap();
        let dart = shared * 2;
        assert_eq!([world.dart_at(dart).face, world.dart_at(dart ^ 1).face], [
            1, 2
        ]);
        let start = world
            .darts()
            .iter()
            .position(|dart| dart.face == 0)
            .unwrap();
        let mut dart = start;
        let mut seen = Vec::new();
        for _ in 0..6 {
            assert_eq!(world.dart_at(dart).face, 0);
            assert!(
                !seen.contains(&dart),
                "the exterior must not close around one half-chart"
            );
            seen.push(dart);
            dart = world.dart_at(dart).next as usize;
        }
        assert_eq!(dart, start);
    }
}
