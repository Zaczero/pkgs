//! Original-ring winding transport across the joined spherical face dual.
//!
//! One mutable winding column follows the shared reversible graph walker.
//! Native directed occurrences supply sparse transitions; structural cuts add
//! no winding. These are construction windings, not source-region admission or
//! polygon occupancy: sides, holes and collapsed support belong to composition.
//! Euler-order change runs retain that transport without a ring×face table.

use super::atoms::{AtomGeometry, NativeAtoms};
use super::cells::SphericalCells;
use super::graph::SourceFragment;
use super::world::WorldCells;
pub(super) use crate::geometry::graph::RingWindings;
use crate::geometry::sources::{SourceCatalog, SourcePath, SourcePathKind};
use crate::work::{Unmetered, Work};

/// One transition walk for settled directed occurrences. The caller supplies
/// the construction's seed and input loans; the walk never reads a site image.
fn transport<'s, I: Iterator<Item = SourceFragment>, S: IntoIterator<Item = i64>>(
    sources: &'s SourceCatalog,
    atoms: &NativeAtoms,
    world: &WorldCells,
    seed: u32,
    seed_values: impl FnOnce(usize) -> S,
    ends: impl Fn(u32) -> [u32; 2],
    fragments: impl Fn(u32) -> I,
    work: &mut impl Work,
) -> crate::error::Result<(RingWindings, Vec<&'s SourcePath>)> {
    work.charge_product_into_error(sources.paths.len(), 1)?;
    work.charge_product_into_error(world.face_count(), 4)?;
    work.charge_product_into_error(world.span_atoms().len(), 4)?;
    let mut rings = Vec::new();
    let path_rings = sources
        .paths
        .iter()
        .map(|path| {
            matches!(path.kind, SourcePathKind::Ring { .. }).then(|| {
                let ring = rings.len();
                rings.push(path);
                ring
            })
        })
        .collect::<Vec<_>>();
    let arcs = world.face_dual();
    let windings = RingWindings::transport(
        seed,
        &arcs,
        seed_values(rings.len()),
        |span, multiplier, state| {
            if !rings.is_empty() {
                let atom = world.span_atom(atoms, span);
                for &occurrence in atoms.occurrences(atom) {
                    work.charge_into_error(1)?;
                    let [a, b] = ends(occurrence);
                    // Crossing canonical left to right subtracts forward current.
                    let delta = if a < b {
                        multiplier.wrapping_neg()
                    } else {
                        multiplier
                    };
                    for fragment in fragments(occurrence) {
                        work.charge_into_error(1)?;
                        if let SourceFragment::Edge { source, .. } = fragment {
                            let (path, _) =
                                sources.original_edge_path(source).expect("original edge");
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "the catalogue issues path IDs over the exact path roster used to build this table"
                            )]
                            let ring = path_rings[path];
                            if let Some(ring) = ring {
                                state.add(ring, delta);
                            }
                        }
                    }
                }
            }
            Ok::<_, crate::error::Error>(())
        },
    )?;
    Ok((windings, rings))
}

pub(super) fn original_ring_windings(
    sources: &SourceCatalog,
    events: &super::graph::original::events::OriginalEvents,
    world: &WorldCells,
) -> crate::error::Result<RingWindings> {
    original_ring_windings_with_work(sources, events, world, &mut Unmetered)
}

pub(super) fn original_ring_windings_with_work(
    sources: &SourceCatalog,
    events: &super::graph::original::events::OriginalEvents,
    world: &WorldCells,
    work: &mut impl Work,
) -> crate::error::Result<RingWindings> {
    use super::graph::original::ring_departure_with_work;

    let atoms = events.atoms();
    let (mut windings, rings) = transport(
        sources,
        atoms,
        world,
        0,
        |count| std::iter::repeat_n(0, count),
        |occurrence| events.occurrence_at_id(occurrence).endpoints,
        |occurrence| events.occurrence_fragments(occurrence),
        work,
    )?;
    for (ring, path) in rings.into_iter().enumerate() {
        let changes = windings.changes(ring).len();
        work.charge_product_into_error(changes, 1)?;
        if changes == 1 {
            // The sewn face dual is connected. A constant zero-seeded
            // potential means no net current across any semantic span.
            // A repeated departure can still report a nonzero local gauge,
            // but there is no boundary that can enclose occupied area.
            continue;
        }
        let SourcePathKind::Ring { interior, hole, .. } = path.kind else {
            unreachable!("transport only collects rings");
        };
        let side = interior.expect("spherical ring side");
        let selected = if hole { side.reversed() } else { side };
        let ([first, last], value) = ring_departure_with_work(events, path, selected, work)?
            .expect("a nonzero current has a directed departure");
        let atom = atoms
            .atoms()
            .binary_search_by_key(&[first.min(last), first.max(last)], |atom| {
                match atom.geometry {
                    AtomGeometry::Point(node) => [node; 2],
                    AtomGeometry::Span(nodes) => nodes,
                }
            })
            .expect("the original departure is a settled atom");
        let atom = u32::try_from(atom).expect("atom count bounded by occurrence count");
        let span = world
            .span_atoms()
            .binary_search(&atom)
            .expect("the original departure survives computational cuts");
        let dart = span.wrapping_mul(2) | usize::from(first > last);
        let shift = value.wrapping_sub(windings.value(ring, world.dart_at(dart).face));
        windings.shift_gauge(ring, shift);
    }
    Ok(windings)
}

impl SphericalCells {
    /// Transport each original ring once and retain only its value changes.
    pub(super) fn ring_windings(&self) -> RingWindings {
        let chart = self.charts.first().expect("the sphere has cube charts");
        let range = self
            .world
            .chart_faces
            .first()
            .expect("cube charts have world face ranges");
        let seed = chart.seed_face.in_world(range);
        transport(
            &self.sources,
            &self.atoms,
            &self.world,
            seed,
            |count| {
                let windings = self.graph.native.probe_windings();
                debug_assert!(count <= windings.len());
                windings.iter().copied().take(count)
            },
            |occurrence| self.graph.occurrence_ends(occurrence),
            |occurrence| self.graph.occurrence_fragments(occurrence),
            &mut Unmetered,
        )
        .expect("unmetered ring winding")
        .0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordinateAxes, Polygon, Shape};

    #[test]
    fn original_departure_normalizes_the_two_sides_after_transport() {
        use super::super::cells::ChartCells;
        use super::super::graph::original::events::OriginalEvents;
        use super::super::world::WorldCells;
        use crate::geometry::embedding_completion::points::ExactPoints;
        use crate::geometry::topology::ExactChartPoint;
        use crate::geometry::{ExactRational, TopologyDomain};
        use crate::work::Unmetered;

        for (wkt, expected) in [
            ("POLYGON((0 0,45 0,0 45,0 0))", [1, 0]),
            ("POLYGON((0 0,0 45,45 0,0 0))", [0, 1]),
        ] {
            let Shape::Polygon(raw) = crate::io::parse_wkt(wkt).unwrap() else {
                unreachable!();
            };
            let shape = Shape::Polygon(Polygon::surface(
                SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
                Vec::new(),
            ));
            let sources = SourceCatalog::collect(
                TopologyDomain::Spherical(GeographicFrame::crs84()),
                std::iter::once(&shape),
                CoordinateAxes::XY,
            )
            .unwrap();
            let events = OriginalEvents::build(&sources).unwrap();
            let mut xy = [[0.0, 0.0]; 3];
            for (word, coordinate) in events.words().iter().zip(raw.shell().unwrap().points()) {
                xy[word.visits()[0] as usize] = [
                    f64::from(matches!(coordinate.x, 45.0)),
                    f64::from(matches!(coordinate.y, 45.0)),
                ];
            }
            let points = ExactPoints::from_exact(
                xy.map(|[x, y]| {
                    ExactChartPoint::from_rationals(
                        ExactRational::from_f64(x),
                        ExactRational::from_f64(y),
                    )
                })
                .to_vec(),
                &mut Unmetered,
            )
            .unwrap();
            let atoms = events.atoms();
            let edges = atoms
                .atoms()
                .iter()
                .map(|atom| {
                    let AtomGeometry::Span(ends) = atom.geometry else {
                        unreachable!();
                    };
                    ends
                })
                .collect();
            let vertices = [0, 1, 2];
            let at = |[x, y]: [f64; 2]| {
                u32::try_from(
                    xy.iter()
                        .position(|&[px, py]| {
                            crate::geometry::same_point(
                                crate::geometry::XY::new(px, py),
                                crate::geometry::XY::new(x, y),
                            )
                        })
                        .unwrap(),
                )
                .unwrap()
            };
            let seed = [at([0.0, 0.0]), at([1.0, 0.0])];
            let chart = ChartCells::from_known(
                vertices.to_vec(),
                edges,
                vec![0, 1, 2],
                &points,
                seed,
                &mut Unmetered,
            )
            .unwrap();
            let world = WorldCells::build_open(vertices.len(), atoms, &[chart]).unwrap();
            let winding = original_ring_windings(&sources, &events, &world).unwrap();
            assert_eq!([winding.value(0, 1), winding.value(0, 0)], expected);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the C++ construction boundary")]
    fn ring_windings_join_all_three_sectors_at_a_cube_corner() {
        use crate::geometry::numerics::product::ExactSign;

        let rows = [
            "POLYGON((40 30,50 30,50 40,40 40,40 30))",
            "POLYGON((40 30,40 40,50 40,50 30,40 30))",
        ]
        .map(|wkt| {
            let Shape::Polygon(raw) = crate::io::parse_wkt(wkt).unwrap() else {
                unreachable!();
            };
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
                Vec::new(),
            ))
        });
        let sources = SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let cells = SphericalCells::build(sources).unwrap();
        let count = cells.world.face_count();
        let windings = cells.ring_windings();
        let mut values = vec![None; count];
        for &face in windings.faces() {
            let row = [windings.value(0, face), windings.value(1, face)];
            assert!(matches!(row, [0, 1] | [1, 0]));
            assert!(values[face as usize].replace(row).is_none());
        }
        assert!(values.iter().all(Option::is_some));
        assert!(values.contains(&Some([0, 1])));
        for ring in 0..windings.ring_count() {
            let expected = windings
                .faces()
                .iter()
                .copied()
                .filter(|&face| windings.value(ring, face) != 0);
            assert!(windings.nonzero_faces(ring).eq(expected));
        }
        let computation = &cells.computation;
        let corner = computation
            .subdivision
            .nodes
            .iter()
            .enumerate()
            .find_map(|(node, location)| {
                (matches!(
                    location.origin,
                    super::super::decomposition::CutOrigin::Corner
                ) && location
                    .direction
                    .iter()
                    .all(|lane| lane.sign() == ExactSign::Positive)
                    && computation.world.incident_darts(node as u32).len() == 3)
                    .then_some(node)
            })
            .unwrap();
        let sectors = computation
            .world
            .incident_darts(u32::try_from(corner).unwrap());
        assert_eq!(sectors.len(), 3);
        for &dart in sectors {
            let face = computation.semantic_face(computation.world.dart_at(dart as usize).face);
            assert_eq!(values[face as usize], Some([1, 0]));
        }
    }
}
