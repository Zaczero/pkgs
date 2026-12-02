//! Known Cartesian incidence imported by the existing cell owner.
//!
//! Coordinates and incidence arrive together. Contacts are checked before
//! topology is materialized; this path never invokes the source router, adds
//! intersection events, or changes a supplied coordinate. Exact source views
//! retain a source-only interface until their target frame admits publication.

use std::ops::ControlFlow;

use super::super::{AtomDeparture, RoundedAtom, RoundedGraph, RoundedUse};
use super::{PlanarInputCells, RoundedCells};
use crate::collections::csr::CsrRows;
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::admission::{
    KnownIncidenceProblem, known_incidence_problem,
};
use crate::geometry::embedding_completion::points::ExactPoints;
use crate::geometry::graph::{CellTopology, RayAxis, RayPoints as _};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{ExactRational, GeometryErrorKind, XY};
use crate::work::Work;

impl RoundedCells {
    /// Import one literal known-incidence assignment without routing or encoding.
    ///
    /// Site and edge indices belong to the caller. Distinct sites must remain
    /// distinct; new contacts return the existing refinement diagnostic rather
    /// than becoming graph vertices. Successful cells retain the ordinary
    /// numeric site order and input-image maps of `RoundedGraph`.
    pub(in crate::geometry) fn from_literal(
        sites: Vec<XY>,
        edges: &[[u32; 2]],
        work: &mut impl Work,
    ) -> Result<ControlFlow<KnownIncidenceProblem, Self>> {
        let mut exact = Vec::with_capacity(sites.len());
        for point in &sites {
            if !point.x.is_finite() || !point.y.is_finite() {
                return Err(GeometryErrorKind::message(
                    "literal assignment contains a nonfinite coordinate",
                ));
            }
            exact.push(ExactChartPoint {
                x: ExactRational::from_f64(point.x),
                y: ExactRational::from_f64(point.y),
            });
        }
        Self::from_known::<false, _>(
            ExactPoints {
                exact,
                rounded: sites,
            },
            edges,
            work,
        )
    }

    /// Import known contacts, using exact coordinates for source-only topology.
    fn from_known<const SOURCE: bool, P: AsRef<[ExactChartPoint]>>(
        points: ExactPoints<P>,
        edges: &[[u32; 2]],
        work: &mut impl Work,
    ) -> Result<ControlFlow<KnownIncidenceProblem, Self>> {
        let sites = &points.rounded;
        let mut representatives = Vec::with_capacity(sites.len());
        for node in 0..sites.len() {
            work.charge_into_error(1)?;
            representatives.push(u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?);
        }
        let mut nonzero = Vec::with_capacity(edges.len());
        let mut input_of_nonzero = Vec::with_capacity(edges.len());
        for (input, &edge) in edges.iter().enumerate() {
            for node in edge {
                if node as usize >= sites.len() {
                    return Err(GeometryErrorKind::message(
                        "literal chord references an unknown supplied site",
                    ));
                }
            }
            if edge[0] != edge[1] {
                nonzero.push(edge);
                input_of_nonzero.push(input);
            }
        }
        if let Some(problem) = known_incidence_problem(&points, &nonzero, &representatives, work)? {
            #[expect(
                clippy::indexing_slicing,
                reason = "the contact audit returns ordinals in the nonzero edge census it was given"
            )]
            let input = |edge: usize| input_of_nonzero[edge];
            let problem = match problem {
                KnownIncidenceProblem::Edges(pair) => KnownIncidenceProblem::Edges(pair.map(input)),
                KnownIncidenceProblem::Point { vertex, edge } => KnownIncidenceProblem::Point {
                    vertex,
                    edge: input(edge),
                },
                KnownIncidenceProblem::Identity => KnownIncidenceProblem::Identity,
            };
            return Ok(ControlFlow::Break(problem));
        }
        drop((nonzero, input_of_nonzero));

        // Preserve the canonical graph's numeric site-order invariant. Only IDs
        // change: node_images and representatives retain every supplied identity.
        if SOURCE {
            try_sort_by(&mut representatives, |&a, &b| {
                let x = points.compare_axis(a, b, RayAxis::X)?;
                if x.is_eq() {
                    points.compare_axis(a, b, RayAxis::Y)
                } else {
                    Ok(x)
                }
            })?;
        } else {
            representatives.sort_unstable_by(|&a, &b| {
                #[expect(clippy::indexing_slicing, reason = "site ordinals were issued by enumerating these same supplied coordinates")]
                let [a, b] = [a, b].map(|site| sites[site as usize]);
                a.x.partial_cmp(&b.x)
                    .expect("finite literal X")
                    .then(a.y.partial_cmp(&b.y).expect("finite literal Y"))
            });
        }
        // The checked contacts and the resulting graph use the same nearest
        // coordinates; permute their hints rather than rounding the sites again.
        let exact = SOURCE.then(|| {
            representatives
                .iter()
                .map(|&node| {
                    points
                        .exact
                        .as_ref()
                        .get(node as usize)
                        .expect("issued representative")
                        .clone()
                })
                .collect::<Vec<_>>()
        });
        let ExactPoints {
            exact: input_exact,
            rounded: sites,
        } = points;
        drop(input_exact);
        let mut node_images = vec![0; sites.len()];
        let mut ordered_sites = Vec::with_capacity(sites.len());
        for &original in &representatives {
            let site = u32::try_from(ordered_sites.len()).expect("admitted literal site count");
            #[expect(
                clippy::indexing_slicing,
                reason = "every representative addresses the original site and its aligned image slot"
            )]
            let (image, point) = (
                &mut node_images[original as usize],
                sites[original as usize],
            );
            *image = site;
            ordered_sites.push(point);
        }
        drop(sites);
        let source = exact.map(|exact| ExactPoints {
            exact,
            rounded: ordered_sites.clone(),
        });

        let mut ordered_edges = Vec::with_capacity(edges.len());
        for (input, &edge) in edges.iter().enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "admission already checked that every edge endpoint names a supplied site"
            )]
            let [a, b] = edge.map(|node| node_images[node as usize]);
            ordered_edges.push((if a < b { [a, b] } else { [b, a] }, input, a > b));
        }
        ordered_edges.sort_unstable_by_key(|&(ends, ..)| ends);
        let mut atoms = Vec::with_capacity(ordered_edges.len());
        let mut uses = Vec::with_capacity(ordered_edges.len());
        let mut departures = vec![AtomDeparture::new(0, false); ordered_edges.len()];
        for group in ordered_edges.chunk_by(|a, b| a.0 == b.0) {
            let &(ends, ..) = group.first().expect("nonempty literal atom group");
            let atom = atoms.len();
            let first = uses.len();
            for &(_, input, reversed) in group {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "sorting retains original input ordinals and each input has one departure"
                )]
                let departure = &mut departures[input];
                *departure = AtomDeparture::new(atom, reversed);
                uses.push(RoundedUse { input, reversed });
            }
            atoms.push(RoundedAtom {
                ends,
                uses: first..uses.len(),
            });
        }
        let original_nodes = CsrRows::singleton_rows(representatives.clone());
        let graph = RoundedGraph {
            sites: ordered_sites,
            lifts: None,
            node_images,
            representatives,
            original_nodes,
            atoms,
            uses,
            input_departures: CsrRows::singleton_rows(departures),
        };
        Ok(ControlFlow::Continue(Self::build_with_coordinates(
            graph,
            source.as_ref(),
            work,
        )?))
    }
}

/// Known exact source incidence without a literal publication capability.
///
/// This reuses the ordinary adjacency, global-face and input-use owners.
/// Rounded witnesses may coincide; callers must obtain source geometry from
/// their original exact sites and admit the target image before publication.
pub(in crate::geometry) struct KnownPlanarCells {
    cells: RoundedCells,
}

impl KnownPlanarCells {
    /// Borrow supplied exact sites for incidence import without noding or field construction.
    pub(in crate::geometry) fn from_exact(
        exact: &[ExactChartPoint],
        edges: &[[u32; 2]],
        work: &mut impl Work,
    ) -> Result<ControlFlow<KnownIncidenceProblem, Self>> {
        let points = ExactPoints::borrow_exact(exact, work)?;
        Ok(
            match RoundedCells::from_known::<true, _>(points, edges, work)? {
                ControlFlow::Continue(cells) => ControlFlow::Continue(Self { cells }),
                ControlFlow::Break(problem) => ControlFlow::Break(problem),
            },
        )
    }

    /// Reuse exact source incidence for an internal membership traversal.
    pub(in crate::geometry) fn into_source_cells(self) -> RoundedCells {
        self.cells
    }

    /// Move an original-site column into native node order without copying its values.
    /// Import retains every supplied site, so its source IDs form a permutation.
    #[expect(
        clippy::indexing_slicing,
        reason = "source representatives are an admitted permutation over the original site bank"
    )]
    pub(in crate::geometry) fn canonicalize_site_column<T>(&self, values: &mut [T]) {
        let sources = self.input_node_ordinals();
        debug_assert_eq!(values.len(), sources.len());
        let mut visited = Vec::new();
        for (start, &original) in sources.iter().enumerate() {
            if original as usize == start {
                continue;
            }
            if visited.is_empty() {
                visited.resize(sources.len(), false);
            }
            if visited[start] {
                continue;
            }
            let mut current = start;
            loop {
                visited[current] = true;
                let original = sources[current] as usize;
                if original == start {
                    break;
                }
                values.swap(current, original);
                current = original;
            }
        }
    }
}

impl PlanarInputCells for KnownPlanarCells {
    fn input_node_ordinals(&self) -> &[u32] {
        self.cells.input_node_ordinals()
    }

    fn input_uses(&self, span: usize) -> &[RoundedUse] {
        self.cells.input_uses(span)
    }

    fn input_node_image(&self, node: u32) -> u32 {
        self.cells.input_node_image(node)
    }

    fn node_observation(&self, node: u32) -> XY {
        self.cells.node_observation(node)
    }
}

impl CellTopology for KnownPlanarCells {
    fn node_count(&self) -> usize {
        self.cells.node_count()
    }
    fn span_count(&self) -> usize {
        self.cells.span_count()
    }
    fn face_count(&self) -> usize {
        self.cells.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.cells.left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells.successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_hosts()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::Unmetered;

    #[test]
    fn source_column_moves_by_native_site_order_without_cloning() {
        struct Unclonable(&'static str);

        let points = [2.0, 0.0, 1.0, 3.0].map(|x| ExactChartPoint {
            x: ExactRational::from_f64(x),
            y: ExactRational::zero(),
        });
        let ControlFlow::Continue(cells) =
            KnownPlanarCells::from_exact(&points, &[], &mut Unmetered).unwrap()
        else {
            panic!("all four isolated sites are distinct");
        };
        let mut values = [
            Unclonable("east"),
            Unclonable("west"),
            Unclonable("middle"),
            Unclonable("fixed"),
        ];
        cells.canonicalize_site_column(&mut values);
        assert_eq!(values.map(|value| value.0), [
            "west", "middle", "east", "fixed"
        ]);
    }

    #[test]
    fn literal_cells_reject_crossings_without_adding_a_node() {
        let sites = vec![
            XY::new(-1.0, 0.0),
            XY::new(1.0, 0.0),
            XY::new(0.0, -1.0),
            XY::new(0.0, 1.0),
        ];
        assert!(matches!(
            RoundedCells::from_literal(sites, &[[0, 1], [2, 3]], &mut Unmetered).unwrap(),
            ControlFlow::Break(KnownIncidenceProblem::Edges([0, 1] | [1, 0])),
        ));
    }

    #[test]
    fn exact_source_cells_keep_a_face_before_conditioned_publication() {
        let origin = ExactRational::from_f64(1e15);
        let low = origin
            .try_add(
                &ExactRational::from_f64(21.0)
                    .try_quotient(&ExactRational::from_f64(32.0))
                    .unwrap(),
            )
            .unwrap();
        let high = origin
            .try_add(
                &ExactRational::from_f64(2.0)
                    .try_quotient(&ExactRational::from_f64(3.0))
                    .unwrap(),
            )
            .unwrap();
        let exact = [
            [low.clone(), ExactRational::zero()],
            [high.clone(), ExactRational::zero()],
            [high, ExactRational::one()],
            [low, ExactRational::one()],
        ]
        .map(|[x, y]| ExactChartPoint { x, y })
        .to_vec();
        let witnesses = exact
            .iter()
            .map(|point| XY::new(point.x.round().unwrap(), point.y.round().unwrap()))
            .collect::<Vec<_>>();
        let edges = [[0, 1], [1, 2], [2, 3], [3, 0]];
        assert!(matches!(
            RoundedCells::from_literal(witnesses, &edges, &mut Unmetered).unwrap(),
            ControlFlow::Break(KnownIncidenceProblem::Edges([0, 0]))
        ));
        let ControlFlow::Continue(source) =
            KnownPlanarCells::from_exact(&exact, &edges, &mut Unmetered).unwrap()
        else {
            panic!("the supplied exact rectangle is proper source incidence");
        };
        assert_eq!(source.node_count(), 4);
        assert_eq!(source.span_count(), 4);
        assert_eq!(source.face_count(), 2);
    }

    #[test]
    fn literal_cells_keep_supplied_center_incidence_and_node_images() {
        let sites = vec![
            XY::new(1.0, 0.0),
            XY::new(0.0, 1.0),
            XY::new(-1.0, 0.0),
            XY::new(0.0, -1.0),
            XY::new(0.0, 0.0),
        ];
        let ControlFlow::Continue(cells) = RoundedCells::from_literal(
            sites.clone(),
            &[[0, 4], [4, 2], [1, 4], [4, 3]],
            &mut Unmetered,
        )
        .unwrap() else {
            panic!("the caller supplied the crossing's complete incidence");
        };
        assert_eq!(cells.node_count(), sites.len());
        assert_eq!(cells.span_count(), 4);
        assert_eq!(cells.face_count(), 1);
        for span in 0..cells.span_count() {
            let forward = u32::try_from(span * 2).unwrap();
            for dart in [forward, forward ^ 1] {
                let [from, to] = cells.dart_nodes(dart);
                assert!(
                    cells
                        .incident_darts(from)
                        .any(|departure| departure == dart)
                );
                assert_eq!(cells.dart_endpoint(cells.successor(dart), false), to);
            }
        }
        for (original, point) in sites.into_iter().enumerate() {
            assert_eq!(
                cells.graph.sites[cells.graph.node_images[original] as usize],
                point
            );
        }
    }

    #[test]
    fn literal_cells_reject_isolated_point_contact() {
        assert!(matches!(
            RoundedCells::from_literal(
                vec![XY::new(-1.0, 0.0), XY::new(1.0, 0.0), XY::new(0.0, 0.0)],
                &[[0, 1]],
                &mut Unmetered,
            )
            .unwrap(),
            ControlFlow::Break(KnownIncidenceProblem::Point { vertex: 2, edge: 0 }),
        ));
    }

    #[test]
    fn known_cells_reject_collapsed_distinct_identities() {
        let at_origin = || ExactChartPoint {
            x: ExactRational::zero(),
            y: ExactRational::zero(),
        };
        assert!(matches!(
            KnownPlanarCells::from_exact(&[at_origin(), at_origin()], &[], &mut Unmetered).unwrap(),
            ControlFlow::Break(KnownIncidenceProblem::Identity)
        ));
    }

    #[test]
    fn known_cells_preserve_noded_overlapping_ring_faces() {
        let sites = [
            (0.0, 0.0),
            (2.0, 0.0),
            (3.0, 0.0),
            (4.0, 0.0),
            (4.0, 4.0),
            (3.0, 4.0),
            (2.0, 4.0),
            (0.0, 4.0),
            (2.0, -1.0),
            (3.0, -1.0),
            (3.0, 5.0),
            (2.0, 5.0),
        ]
        .map(|(x, y)| ExactChartPoint {
            x: ExactRational::from_f64(x),
            y: ExactRational::from_f64(y),
        });
        let edges = [
            [0, 1],
            [1, 2],
            [2, 3],
            [3, 4],
            [4, 5],
            [5, 6],
            [6, 7],
            [7, 0],
            [8, 9],
            [9, 2],
            [2, 5],
            [5, 10],
            [10, 11],
            [11, 6],
            [6, 1],
            [1, 8],
        ];
        let ControlFlow::Continue(cells) =
            KnownPlanarCells::from_exact(&sites, &edges, &mut Unmetered).unwrap()
        else {
            panic!("the source already nodes every crossing");
        };
        assert_eq!(cells.node_count(), 12);
        assert_eq!(cells.span_count(), 16);
        assert_eq!(cells.face_count(), 6);
        for input in 0..12 {
            assert_eq!(
                cells.input_node_ordinals()[cells.input_node_image(input) as usize],
                input
            );
        }
    }

    #[test]
    fn known_exact_cells_distinguish_isolated_contact_from_nearby_point() {
        let half_ulp = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(2.0_f64.powi(54)))
            .unwrap();
        let point = |x: ExactRational, y: ExactRational| ExactChartPoint { x, y };
        let endpoints = [
            point(ExactRational::zero(), ExactRational::one()),
            point(ExactRational::from_f64(2.0), ExactRational::one()),
        ];
        let mut separate = endpoints.to_vec();
        separate.push(point(
            ExactRational::one(),
            ExactRational::one().try_add(&half_ulp).unwrap(),
        ));
        assert!(matches!(
            KnownPlanarCells::from_exact(&separate, &[[0, 1]], &mut Unmetered).unwrap(),
            ControlFlow::Continue(_)
        ));

        let mut contact = endpoints.to_vec();
        contact.push(point(ExactRational::one(), ExactRational::one()));
        assert!(matches!(
            KnownPlanarCells::from_exact(&contact, &[[0, 1]], &mut Unmetered).unwrap(),
            ControlFlow::Break(KnownIncidenceProblem::Point { vertex: 2, edge: 0 })
        ));
    }

    #[test]
    fn literal_zero_alias_keeps_original_contact_edge_indices() {
        assert!(matches!(
            RoundedCells::from_literal(
                vec![XY::new(-1.0, 0.0), XY::new(1.0, 0.0), XY::new(0.0, 0.0)],
                &[[0, 0], [0, 1]],
                &mut Unmetered,
            )
            .unwrap(),
            ControlFlow::Break(KnownIncidenceProblem::Point { vertex: 2, edge: 1 }),
        ));
    }

    #[test]
    fn literal_cells_use_cartesian_coordinates_without_angular_admission() {
        let ControlFlow::Continue(cells) = RoundedCells::from_literal(
            vec![
                XY::new(10_000_000.0, 20_000_000.0),
                XY::new(11_000_000.0, 20_000_000.0),
                XY::new(11_000_000.0, 21_000_000.0),
                XY::new(10_000_000.0, 21_000_000.0),
            ],
            &[[0, 1], [1, 2], [2, 3], [3, 0]],
            &mut Unmetered,
        )
        .unwrap() else {
            panic!("a proper projected square needs no new contacts");
        };
        assert_eq!(cells.node_count(), 4);
        assert_eq!(cells.span_count(), 4);
        assert_eq!(cells.face_count(), 2);
    }
}
