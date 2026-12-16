//! Shared known-assignment inputs and source-directed sampling feedback.
//!
//! Target owners materialize the supplied incidence in their native coordinate
//! model. Original attributes remain with the caller; rejection proposes source
//! sampling locations and never creates an intersection or replacement vertex.

use super::areal::{CellArealSignature, ProofSpan};
use crate::geographic::GeodeticPole;
use crate::geometry::graph::CellTopology;
use crate::geometry::{ExactRational, Point};

pub(in crate::geometry) mod feedback;
pub(in crate::geometry) mod plane;

/// Independent target-site fact, separate from a directed boundary germ.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum RegionalSite {
    /// A complete image enclosure excludes this site; any empty host suffices.
    Excluded(Point),
    /// A surface bijection carries a known open source face to this site.
    /// Match its canonical rank, not just its selected or unselected state.
    SourceFace {
        ray: [f64; 3],
        hint: Point,
        rank: u32,
    },
}

impl RegionalSite {
    /// For refinement feedback only. Never reconstruct a proof ray from its hint.
    pub(in crate::geometry) const fn hint(self) -> Point {
        match self {
            Self::Excluded(hint) | Self::SourceFace { hint, .. } => hint,
        }
    }
}

/// Source-established reference for a complete geographic image.
///
/// Both chart and spherical codecs still compare the complete source face,
/// host and fan signature. An excluded point supplies the exterior reference;
/// a regional site separately binds a caller-proven target host.
/// Neither reference selects the inside of an independently interpreted ring.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum MappedGeographicReference {
    /// A closed source retains its complete computational wall component.
    ClosedWall {
        anchor_wall: u32,
        map_reversed: bool,
    },
    /// The actual selected inverse cannot reach this physical target pole.
    ExcludedPole(GeodeticPole),
    /// The source and target each have one wall-free coarsened face.
    Undivided {
        /// Whether the actual physical map reverses left and right.
        map_reversed: bool,
    },
    /// The caller independently establishes the host of a target site.
    ///
    /// The source root remains in `RegionReference`; this site is an independent
    /// occupancy fact located in the target candidate before admission.
    Regional {
        /// Site to locate in the actual target candidate.
        site: RegionalSite,
        /// Whether the actual coordinate map reverses physical left and right.
        map_reversed: bool,
    },
}

impl MappedGeographicReference {
    /// Physical orientation, before the target's native axis convention.
    pub(in crate::geometry) const fn map_reversed(self) -> bool {
        match self {
            Self::Regional { map_reversed, .. }
            | Self::ClosedWall { map_reversed, .. }
            | Self::Undivided { map_reversed } => map_reversed,
            Self::ExcludedPole(_) => false,
        }
    }
}

/// Existing source root kept independent of the regional site fact.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum GeographicFaceRoot {
    /// Complete source computational-wall component.
    ClosedWall(u32),
    /// Directed source-selected side of a retained wall.
    SourceFaceGerm(u32),
}

/// Borrowed facts for one geographic regional candidate.
///
/// Occupancy is owned by the source-composition layer and remains outside the
/// geometric cell signature. `root` keeps the existing source topology
/// root; `site` independently checks the selected side.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct GeographicRegionalAdmission<'a> {
    /// Source face and directed-wall signature.
    pub(in crate::geometry) source: &'a CellArealSignature,
    /// Source occupancy indexed by canonical coarsened face rank.
    pub(in crate::geometry) occupied_faces: &'a [bool],
    /// Existing source root; it is not the site fact.
    pub(in crate::geometry) root: GeographicFaceRoot,
    /// Site whose host must agree with the source proof.
    pub(in crate::geometry) site: RegionalSite,
    /// Reverses the source physical-left/right side correspondence.
    pub(in crate::geometry) map_reversed: bool,
}

/// Complete candidate admission input, borrowing composed source authority.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum GeographicAdmission<'a> {
    /// Existing closed-source atlas reference.
    ClosedWall {
        source: &'a CellArealSignature,
        anchor_wall: u32,
        /// Actual map orientation, excluding source and target frame parity.
        map_reversed: bool,
    },
    /// No source face is unoccupied, so a negative-site witness is inapplicable.
    AllFacesOccupied {
        source: &'a CellArealSignature,
        root: GeographicFaceRoot,
        map_reversed: bool,
    },
    /// Existing analytically excluded physical target pole.
    ExcludedPole {
        source: &'a CellArealSignature,
        pole: GeodeticPole,
    },
    /// Wall-free source selection; no outside-site probe or synthetic outline.
    Undivided {
        source: &'a CellArealSignature,
        /// Physical-map orientation, independent of source and target frame parity.
        map_reversed: bool,
    },
    /// Regional source occupancy plus a distinct, caller-established target site.
    Regional(GeographicRegionalAdmission<'a>),
}

impl GeographicAdmission<'_> {
    /// Source face signature shared by the native candidate owners.
    pub(in crate::geometry) const fn source(&self) -> &CellArealSignature {
        match self {
            Self::ClosedWall { source, .. }
            | Self::AllFacesOccupied { source, .. }
            | Self::ExcludedPole { source, .. }
            | Self::Undivided { source, .. } => source,
            Self::Regional(regional) => regional.source,
        }
    }

    /// Existing topological root, independent of any regional site.
    pub(in crate::geometry) const fn face_root(&self) -> Option<GeographicFaceRoot> {
        match self {
            Self::ClosedWall { anchor_wall, .. } => {
                Some(GeographicFaceRoot::ClosedWall(*anchor_wall))
            },
            Self::AllFacesOccupied { root, .. } => Some(*root),
            Self::Regional(regional) => Some(regional.root),
            Self::ExcludedPole { .. } | Self::Undivided { .. } => None,
        }
    }

    /// Analytically excluded poles, with the exterior reference first.
    pub(in crate::geometry) const fn excluded_poles(&self) -> &'static [GeodeticPole] {
        match self {
            Self::ExcludedPole {
                pole: GeodeticPole::North,
                ..
            } => &[GeodeticPole::North],
            Self::ExcludedPole {
                pole: GeodeticPole::South,
                ..
            } => &[GeodeticPole::South],
            Self::ClosedWall { .. }
            | Self::AllFacesOccupied { .. }
            | Self::Undivided { .. }
            | Self::Regional(_) => &[],
        }
    }

    /// Actual coordinate-map handedness, separate from target-axis handedness.
    pub(in crate::geometry) const fn map_reversed(&self) -> bool {
        match self {
            Self::ClosedWall { map_reversed, .. }
            | Self::AllFacesOccupied { map_reversed, .. }
            | Self::Undivided { map_reversed, .. } => *map_reversed,
            Self::Regional(regional) => regional.map_reversed,
            Self::ExcludedPole { .. } => false,
        }
    }

    /// Borrow the regional source fact only for the caller-established mode.
    pub(in crate::geometry) const fn regional(&self) -> Option<&GeographicRegionalAdmission<'_>> {
        match self {
            Self::Regional(regional) => Some(regional),
            Self::ClosedWall { .. }
            | Self::AllFacesOccupied { .. }
            | Self::ExcludedPole { .. }
            | Self::Undivided { .. } => None,
        }
    }
}

/// Locate a proof site in the same candidate cells and require one coarsened
/// open face. Transparent Q cuts and spherical scaffold sectors may contribute
/// several native hosts; they are unambiguous when all coarsen to one face.
pub(in crate::geometry) fn coarsened_point_host(
    topology: &impl CellTopology,
    candidate: &CellArealSignature,
    nodes: &[u32],
) -> Option<u32> {
    let mut canonical = None;
    for &node in nodes {
        let mut incident = topology.incident_darts(node).peekable();
        if incident.peek().is_none() {
            let mut found = false;
            for (host_node, face) in topology.isolated_hosts() {
                if host_node == node {
                    found = true;
                    let face = candidate.try_canonical_face(face)?;
                    if canonical.is_some_and(|previous| previous != face) {
                        return None;
                    }
                    canonical = Some(face);
                }
            }
            if !found {
                return None;
            }
            continue;
        }
        for dart in incident {
            for side in [dart, dart ^ 1] {
                let native = topology.left_face(side);
                let face = candidate.try_canonical_face(native)?;
                if canonical.is_some_and(|previous| previous != face) {
                    return None;
                }
                canonical = Some(face);
            }
        }
    }
    canonical
}

impl GeographicRegionalAdmission<'_> {
    /// A candidate must preserve the complete correspondence and bind the
    /// independently certified site to one unambiguous coarsened host.
    pub(in crate::geometry) fn admits(
        &self,
        candidate: &CellArealSignature,
        target_host: Option<u32>,
    ) -> bool {
        self.source.signature.matches(&candidate.signature)
            && target_host.is_some_and(|host| match self.site {
                RegionalSite::Excluded(_) => self.occupied_faces.get(host as usize) == Some(&false),
                RegionalSite::SourceFace { rank, .. } => host == rank,
            })
    }
}

/// Request source curves bounding a face whose target host contradicts source
/// occupancy. A missing host requests every source wall near the probe.
pub(in crate::geometry) fn regional_face_feedback(
    edges: &[MappedEdge],
    face: Option<u32>,
    near: Point,
) -> Vec<MappedSampleRequest> {
    let mut requests = edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| {
            matches!(edge.role, ProofSpan::Wall(_))
                && face.is_none_or(|face| edge.source_faces.contains(&face))
        })
        .map(|(edge, _)| MappedSampleRequest::Curve { edge, near })
        .collect::<Vec<_>>();
    if requests.is_empty() && face.is_some() {
        requests.extend(
            edges
                .iter()
                .enumerate()
                .filter(|(_, edge)| matches!(edge.role, ProofSpan::Wall(_)))
                .map(|(edge, _)| MappedSampleRequest::Curve { edge, near }),
        );
    }
    requests
}

/// A source-geometry sampling location exposed by candidate rejection.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum MappedSampleRequest<Location = Point> {
    /// Refine the caller chord near this representation-specific location.
    /// Ordinary native admission returns a target point; rational planar
    /// admission returns a geometric chord fraction.
    Curve { edge: usize, near: Location },
    /// Refine departures incident to this stable source vertex.
    Vertex(u32),
}

/// A geometric seed on the supplied caller chord, not an original field inverse.
///
/// The caller transports it through that chord's retained sampler interval.
/// Even zero and one confer no literal original endpoint preference.
#[derive(Clone)]
pub(in crate::geometry) struct ChordFraction {
    /// Clamped `[0, 1]` fraction in the supplied chord's directed traversal.
    pub(in crate::geometry) parameter: ExactRational,
}

/// Complete known-incidence admission or source-directed refinement requests.
pub(in crate::geometry) enum MappedAttempt<C, Location = Point> {
    /// Supplied coordinates preserve incidence and source open faces.
    /// The consumer still owns publication in its output representation.
    Admitted(C),
    /// Sample source geometry again; these locations are not new graph events.
    Refine(Vec<MappedSampleRequest<Location>>),
}

/// One coordinate port of a known physical candidate vertex.
///
/// Multiple ports may share a node only when the target model identifies their
/// coordinates, such as geographic seam or pole aliases.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct MappedPort<Position = Point> {
    /// XY in the admission entry's coordinate frame. Attributes stay in the
    /// original-record resolver.
    pub(in crate::geometry) point: Position,
    /// Index in the caller's physical-vertex column, independent of port index.
    pub(in crate::geometry) node: u32,
}

/// One directed candidate chord; repeated source tags express subdivision.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct MappedEdge {
    /// Origin and arrival indices in the supplied port column.
    pub(in crate::geometry) ports: [u32; 2],
    /// Stable source directed curve identity and wall/line role.
    pub(in crate::geometry) role: ProofSpan,
    /// Source-derived coarsened open faces on physical left and right.
    pub(in crate::geometry) source_faces: [u32; 2],
}

impl MappedEdge {
    /// Read a chord via an input ordinal retained by the native construction.
    #[expect(
        clippy::indexing_slicing,
        reason = "native input ordinals name this same admitted chord census"
    )]
    pub(in crate::geometry) const fn at(edges: &[Self], input: usize) -> Self {
        edges[input]
    }

    /// Source faces in the caller's oriented side order.
    ///
    /// The caller combines its native traversal and orientation before asking
    /// for the left/right pair. Source role direction is independent of map parity.
    pub(in crate::geometry) const fn source_faces_in(self, reversed: bool) -> [u32; 2] {
        let [left, right] = self.source_faces;
        if reversed {
            [right, left]
        } else {
            [left, right]
        }
    }
}

#[cfg(test)]
pub(in crate::geometry) mod test_support {
    use super::*;
    use crate::geometry::Shape;
    use crate::geometry::embedding_completion::areal::ArealSignature;
    use crate::geometry::graph::{ArealLayout, selected_layout};
    use crate::geometry::space::DirectedRegionAdmission;
    use crate::geometry::topology::SelectedChartComplex;
    use crate::work::Unmetered;

    const HEIGHT: f64 = 1.0e-10;

    /// Source-owned Chart cells and their literal candidate boundary.
    pub(in crate::geometry) struct ChartSource {
        pub(in crate::geometry) frame: crate::geographic::GeographicFrame,
        pub(in crate::geometry) source: CellArealSignature,
        pub(in crate::geometry) occupied_faces: Vec<bool>,
        pub(in crate::geometry) root: Option<GeographicFaceRoot>,
        pub(in crate::geometry) ports: Vec<MappedPort>,
        pub(in crate::geometry) vertices: Vec<Option<u32>>,
        pub(in crate::geometry) edges: Vec<MappedEdge>,
        source_sites: Vec<Point>,
        ca_edge: Option<usize>,
    }

    impl ChartSource {
        /// Map source sites and optionally insert one source-linked boundary subdivision.
        pub(in crate::geometry) fn assignment(
            &self,
            map: impl Fn(Point) -> Point,
            ca_break: Option<Point>,
        ) -> (Vec<MappedPort>, Vec<Option<u32>>, Vec<MappedEdge>) {
            let mut ports = self
                .ports
                .iter()
                .zip(&self.source_sites)
                .map(|(port, &source)| MappedPort {
                    point: map(source),
                    node: port.node,
                })
                .collect::<Vec<_>>();
            let mut vertices = self.vertices.clone();
            let mut edges = self.edges.clone();
            if let Some(point) = ca_break {
                let ca_edge = self
                    .ca_edge
                    .expect("the Chart triangle fixture owns its original C-A span");
                let edge = edges[ca_edge];
                let node = u32::try_from(vertices.len()).unwrap();
                let port = u32::try_from(ports.len()).unwrap();
                vertices.push(None);
                ports.push(MappedPort { point, node });
                edges.splice(ca_edge..=ca_edge, [
                    MappedEdge {
                        ports: [edge.ports[0], port],
                        ..edge
                    },
                    MappedEdge {
                        ports: [port, edge.ports[1]],
                        ..edge
                    },
                ]);
            }
            (ports, vertices, edges)
        }

        pub(in crate::geometry) fn regional_admission(
            &self,
            unselected_site: Point,
            map_reversed: bool,
        ) -> Option<GeographicAdmission<'_>> {
            Some(GeographicAdmission::Regional(GeographicRegionalAdmission {
                source: &self.source,
                occupied_faces: &self.occupied_faces,
                root: self.root?,
                site: RegionalSite::Excluded(unselected_site),
                map_reversed,
            }))
        }

        pub(in crate::geometry) fn undivided_admission(
            &self,
            map_reversed: bool,
        ) -> Option<GeographicAdmission<'_>> {
            self.root
                .is_none()
                .then_some(GeographicAdmission::Undivided {
                    source: &self.source,
                    map_reversed,
                })
        }

        pub(in crate::geometry) fn ca_source_use(&self) -> Option<ProofSpan> {
            self.ca_edge.map(|edge| self.edges[edge].role)
        }

        pub(in crate::geometry) fn ca_edge_index(&self) -> Option<usize> {
            self.ca_edge
        }
    }

    /// Build a native source fixture using the production Q chart-cell owner.
    pub(in crate::geometry) fn chart_source(shape: &Shape) -> ChartSource {
        chart_source_rows(std::slice::from_ref(shape), false)
    }

    /// Include original row recipients even when Full absorbs their support.
    pub(in crate::geometry) fn chart_source_rows(
        rows: &[Shape],
        retain_recipients: bool,
    ) -> ChartSource {
        chart_source_rows_selected(rows, retain_recipients, None)
    }

    /// Select one original row while retaining the complete source construction.
    fn chart_source_rows_selected(
        rows: &[Shape],
        retain_recipients: bool,
        selected_row: Option<usize>,
    ) -> ChartSource {
        let frame = crate::geographic::GeographicFrame::crs84();
        // These fixtures are written in the source frame: their directed rings
        // select the intended original regions before any physical reflection.
        let admitted = DirectedRegionAdmission::default().admit_shapes(rows, |_| true);
        let rows = admitted.as_deref().unwrap_or(rows);
        let source_complex = SelectedChartComplex::build_rows(rows, frame).unwrap();
        let layout = selected_row.map_or_else(
            || source_complex.conversion_layout(),
            |row| {
                selected_layout(
                    &source_complex,
                    &source_complex.conversion_row_selection(row),
                )
            },
        );
        let recipients = if retain_recipients {
            (0..rows.len())
                .map(|row| {
                    selected_layout(
                        &source_complex,
                        &source_complex.conversion_row_selection(row),
                    )
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let mut roles = vec![ProofSpan::Omitted; source_complex.span_count()];
        for selected in std::iter::once(&layout).chain(recipients.iter()) {
            if let ArealLayout::Boundaries(boundaries) = &selected.areal {
                for (_, walk) in boundaries {
                    for &dart in walk.darts() {
                        roles[(dart / 2) as usize] = ProofSpan::Wall(dart & !1);
                    }
                }
            }
        }
        for walk in layout
            .lines
            .iter()
            .chain(recipients.iter().flat_map(|layout| &layout.lines))
        {
            for &dart in walk.darts() {
                let role = &mut roles[(dart / 2) as usize];
                if matches!(role, ProofSpan::Omitted) {
                    *role = ProofSpan::Line(dart & !1);
                }
            }
        }
        let reverse_native = !source_complex.native_left_is_physical_left();
        let stable_germ = roles.iter().find_map(|role| match role {
            ProofSpan::Wall(dart) => Some(*dart ^ u32::from(reverse_native)),
            ProofSpan::Omitted | ProofSpan::Line(_) => None,
        });
        let mut stable_vertices = vec![None; source_complex.node_count()];
        let mut native_nodes = roles
            .iter()
            .enumerate()
            .filter(|(_, role)| !matches!(role, ProofSpan::Omitted))
            .flat_map(|(span, _)| source_complex.span_nodes(span))
            .collect::<Vec<_>>();
        native_nodes.extend(layout.points.iter().copied());
        native_nodes.extend(
            recipients
                .iter()
                .flat_map(|layout| layout.points.iter().copied()),
        );
        native_nodes.sort_unstable();
        native_nodes.dedup();
        for &node in &native_nodes {
            stable_vertices[node as usize] = Some(node);
        }
        let source = stable_germ
            .map_or_else(
                || {
                    ArealSignature::from_cells_without_walls(
                        &source_complex,
                        &roles,
                        &stable_vertices,
                        reverse_native,
                        &mut Unmetered,
                    )
                },
                |germ| {
                    ArealSignature::from_cells_with_face_germ(
                        &source_complex,
                        &roles,
                        &stable_vertices,
                        germ,
                        reverse_native,
                        &mut Unmetered,
                    )
                },
            )
            .unwrap();
        let mut occupied_faces = vec![false; source.parent_faces.len()];
        let row_support = source_complex.row_support();
        for (face, &coarsened) in source.native_face_ranks().iter().enumerate() {
            let face = u32::try_from(face).unwrap();
            occupied_faces[coarsened as usize] |= selected_row.map_or_else(
                || row_support.any_face(face),
                |row| row_support.face(row, face),
            );
        }
        let mut ports = Vec::with_capacity(native_nodes.len());
        let mut vertices = Vec::with_capacity(native_nodes.len());
        let mut source_sites = Vec::with_capacity(native_nodes.len());
        let mut node_ports = vec![None; source_complex.node_count()];
        for &native in &native_nodes {
            let port = u32::try_from(ports.len()).unwrap();
            node_ports[native as usize] = Some(port);
            let site = source_complex.node(native);
            source_sites.push(site);
            vertices.push(Some(native));
            ports.push(MappedPort {
                point: image(site, false),
                node: node_ports[native as usize].unwrap(),
            });
        }
        let mut edges = Vec::new();
        let mut ca_edge = None;
        for (span, &role) in roles.iter().enumerate() {
            let (ProofSpan::Wall(_) | ProofSpan::Line(_)) = role else {
                continue;
            };
            let nodes = source_complex.span_nodes(span);
            let ports_for_edge = nodes.map(|node| {
                node_ports[node as usize].expect("semantic boundary nodes have physical ports")
            });
            let dart = u32::try_from(span.wrapping_mul(2)).unwrap();
            let mut source_faces = [
                source.canonical_face(source_complex.left_face(dart)),
                source.canonical_face(source_complex.left_face(dart ^ 1)),
            ];
            if reverse_native {
                source_faces.reverse();
            }
            let edge = MappedEdge {
                ports: ports_for_edge,
                role,
                source_faces,
            };
            // Root 2 is the triangle's original C→A interval. A native
            // scaffold may split it, so locate the actual retained piece
            // containing the source midpoint rather than comparing rounded XY.
            let contains_ca_midpoint = source_complex
                .conversion_span_sources(dart)
                .unwrap()
                .into_iter()
                .any(|(root, [a, b])| root.index() == 2 && a.min(b) < 0.5 && a.max(b) > 0.5);
            if contains_ca_midpoint {
                ca_edge = Some(edges.len());
            }
            edges.push(edge);
        }
        ChartSource {
            frame,
            source,
            occupied_faces,
            root: stable_germ.map(GeographicFaceRoot::SourceFaceGerm),
            ports,
            vertices,
            edges,
            source_sites,
            ca_edge,
        }
    }

    /// Small positive-height Chart triangle for the bilinear reversal control.
    pub(in crate::geometry) fn chart_triangle() -> ChartSource {
        let shape =
            crate::io::parse_wkt(&format!("POLYGON ((0 0, 1 0, 2 {HEIGHT}, 0 0))")).unwrap();
        // This original point occupies the otherwise chosen antipodal Q cut.
        // It belongs to a different, unselected source row and is not a proof
        // vertex; the triangle's actual C–A midpoint remains unsplit.
        let context = Shape::Point(Point::new_raw_xy(-179.0, 20.0));
        chart_source_rows_selected(&[shape, context], false, Some(0))
    }

    /// Exact orientation and witness facts that distinguish the parent triangle.
    pub(in crate::geometry) fn assert_parent_triangle_counterexample() {
        use crate::geometry::numerics::product::ExactSign;
        use crate::geometry::segments::stored_orientation_sign;

        let source = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(1.0, 0.0),
            Point::new_raw_xy(2.0, HEIGHT),
        ];
        assert_eq!(
            stored_orientation_sign(
                source[0].x,
                source[0].y,
                source[1].x,
                source[1].y,
                source[2].x,
                source[2].y,
            ),
            ExactSign::Positive
        );
        let endpoint_image = source.map(|point| image(point, false));
        assert_eq!(
            stored_orientation_sign(
                endpoint_image[0].x,
                endpoint_image[0].y,
                endpoint_image[1].x,
                endpoint_image[1].y,
                endpoint_image[2].x,
                endpoint_image[2].y,
            ),
            ExactSign::Negative
        );
        let positive_face_witness = image(Point::new_raw_xy(1.0, HEIGHT * 0.25), false);
        assert!(
            positive_face_witness.y > endpoint_image[1].y,
            "the mapped selected-face witness lies above the endpoint-only triangle"
        );
        let break_point = image(Point::new_raw_xy(1.0, HEIGHT * 0.5), false);
        assert_eq!(
            stored_orientation_sign(
                endpoint_image[0].x,
                endpoint_image[0].y,
                endpoint_image[1].x,
                endpoint_image[1].y,
                break_point.x,
                break_point.y,
            ),
            ExactSign::Positive
        );
        assert_eq!(
            stored_orientation_sign(
                endpoint_image[1].x,
                endpoint_image[1].y,
                endpoint_image[2].x,
                endpoint_image[2].y,
                break_point.x,
                break_point.y,
            ),
            ExactSign::Positive
        );
    }

    pub(in crate::geometry) fn grid_image(point: Point, map_reversed: bool) -> Point {
        image(point, map_reversed)
    }

    pub(in crate::geometry) fn grid_break_image(map_reversed: bool) -> Point {
        image(Point::new_raw_xy(1.0, HEIGHT * 0.5), map_reversed)
    }

    pub(in crate::geometry) fn west_longitude_frame() -> crate::geographic::GeographicFrame {
        use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};

        let degree = AngularFactor::try_new("degree", std::f64::consts::PI / 180.0).unwrap();
        GeographicFrame::try_new_with_orientation(
            degree,
            degree,
            0.0,
            GeographicAxisOrientation::from_axis_directions(false, true),
        )
        .unwrap()
    }

    fn image(point: Point, map_reversed: bool) -> Point {
        let latitude_shift = HEIGHT * point.x.min(2.0 - point.x);
        Point::new_raw_xy(
            if map_reversed { -point.x } else { point.x },
            point.y + latitude_shift,
        )
    }
}
